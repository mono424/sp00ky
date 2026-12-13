// The room relay (`relay: true`, the client's `channels.share`) of a
// Cloudflare project: apps/relay's protocol v1 in a Durable Object of the
// project's own Worker, at `wss://{slug}.db.<domain>/room`.
//
// One object (`RELAY`, named "rooms") holds all of the project's rooms, see
// relay-core.mjs for why. It uses the WebSocket Hibernation API: sockets stay
// open while the object sleeps, the runtime answers the clients' `{"t":"ping"}`
// without waking it, and an alarm closes what is overdue (a missing hello, an
// over-long session, a silent socket).
//
// What apps/relay has and this cannot: an outbound queue limit (a Worker
// cannot see how much it has buffered for a socket) and server-sent WebSocket
// pings (the clients' ping frames, every 20 s, stand in for them).

import { DurableObject } from "cloudflare:workers";
import { PING, PONG, RELAY_PATH, RelayCore, allowedOrigins, originAllowed, surrealVerifier } from "./relay-core.mjs";

export { RELAY_PATH };

function log(level, message, fields = {}) {
	const line = JSON.stringify({ level: level.toUpperCase(), target: "sp00ky_relay", message, ...fields });
	if (level === "warn" || level === "error") console.warn(line);
	else if (level !== "debug") console.log(line);
}

/** Whether a request is for the relay: `GET /room` with a WebSocket upgrade. */
export function isRelayRequest(request, url) {
	return url.pathname === RELAY_PATH && (request.headers.get("Upgrade") ?? "").toLowerCase() === "websocket";
}

/** The Worker side: the origin check, then the project's relay object. */
export function relayFetch(request, env) {
	if (!env.RELAY) return new Response("this Worker has no room relay", { status: 404 });
	if (!originAllowed(allowedOrigins(env.SPKY_RELAY_ALLOWED_ORIGINS), request.headers.get("Origin"))) {
		return new Response("origin not allowed", { status: 403 });
	}
	return env.RELAY.get(env.RELAY.idFromName("rooms")).fetch(request);
}

export class RelayDo extends DurableObject {
	constructor(ctx, env) {
		super(ctx, env);
		ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair(PING, PONG));
		let verify;
		try {
			verify = surrealVerifier({ url: env.SPKY_DB_URL, ns: env.SPKY_DB_NS, db: env.SPKY_DB_DB });
		} catch (e) {
			const why = String(e?.message ?? e);
			log("error", "the relay has no usable SPKY_DB_URL", { why });
			verify = async () => ({ error: "unavailable", why });
		}
		this.core = new RelayCore({
			verify,
			sockets: () => ctx.getWebSockets(),
			pingedAt: (ws) => ctx.getWebSocketAutoResponseTimestamp(ws)?.getTime() ?? 0,
			log,
		});
		this.core.restore(ctx.getWebSockets());
	}

	async fetch(request) {
		if ((request.headers.get("Upgrade") ?? "").toLowerCase() !== "websocket") {
			return new Response("expected a WebSocket upgrade", { status: 426 });
		}
		const { 0: client, 1: server } = new WebSocketPair();
		this.ctx.acceptWebSocket(server);
		this.core.accept(server);
		await this.arm();
		return new Response(null, { status: 101, webSocket: client });
	}

	async webSocketMessage(ws, message) {
		if (await this.core.message(ws, message)) await this.arm();
	}

	async webSocketClose(ws, code, reason) {
		this.core.close(ws);
		try {
			ws.close(code === 1005 || code === 1006 ? 1000 : code, reason);
		} catch {
			// Already closed.
		}
	}

	async webSocketError(ws) {
		this.core.close(ws);
	}

	async alarm() {
		await this.arm();
	}

	/** Close what is overdue and set the alarm for the next thing that is due. */
	async arm() {
		const next = this.core.tick();
		if (next === null) {
			await this.ctx.storage.deleteAlarm();
			return;
		}
		const current = await this.ctx.storage.getAlarm();
		if (current === null || current > next || current < Date.now()) {
			await this.ctx.storage.setAlarm(next);
		}
	}
}
