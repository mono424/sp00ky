// The room relay of `apps/relay` (protocol v1, see apps/relay/README.md),
// written against WebSocket-like objects so it runs both in the RelayDo
// Durable Object (relay.mjs) and under `node --test` with fake sockets.
//
// One RelayCore holds every room of a project: the user is only known from the
// hello, the first frame after the upgrade, so the Worker cannot pick an object
// per user before it hands the socket over. That is the relay process's shape
// too. A socket's own state lives in its attachment (serializeAttachment), so
// the rooms come back from the sockets when a hibernated object wakes up.
//
// The protocol is the contract the TS, Dart and Rust clients speak. Keep it in
// step with apps/relay: same frames, same codes, same limits.

export const RELAY_PATH = "/room";
export const PROTOCOL_VERSION = 1;
export const PING = '{"t":"ping"}';
export const PONG = '{"t":"pong"}';

/** The relay's defaults (apps/relay `Config::default`). */
export const DEFAULTS = Object.freeze({
	maxFrameBytes: 65_536,
	maxRoomPeers: 16,
	rateBurst: 400,
	ratePerSec: 200,
	rateDropLimit: 1000,
	helloTimeoutMs: 10_000,
	idleTimeoutMs: 60_000,
	sessionMaxMs: 3_600_000,
	/** Frames a socket may send while its hello is still being checked. */
	maxPending: 64,
});

/** 1 to 64 characters of `[A-Za-z0-9_-]`: goes into a frame without escaping. */
export function validPeer(peer) {
	return typeof peer === "string" && /^[A-Za-z0-9_-]{1,64}$/.test(peer);
}

/** Worth a round trip to the database: printable ASCII, at most 8 KiB. */
export function plausibleToken(token) {
	return typeof token === "string" && token.length > 0 && token.length <= 8192 && /^[\x21-\x7e]+$/.test(token);
}

/** The JSON value a text frame holds, if it is an object with a string `t`. */
export function parseClientFrame(text) {
	let v;
	try {
		v = JSON.parse(text);
	} catch {
		return null;
	}
	if (!v || typeof v !== "object" || Array.isArray(v) || typeof v.t !== "string") return null;
	return v;
}

/** `{ token, peer }` of a hello, or `{ error }` with what is wrong with it. */
export function parseHello(text) {
	const f = parseClientFrame(text);
	if (!f || f.t !== "hello") return { error: "the first frame must be a hello" };
	if (f.v !== PROTOCOL_VERSION) return { error: "unsupported protocol version, this relay speaks v 1" };
	if (typeof f.token !== "string") return { error: "hello has no token" };
	if (!validPeer(f.peer)) return { error: "peer must be 1 to 64 characters of [A-Za-z0-9_-]" };
	return { token: f.token, peer: f.peer };
}

const WS = " \t\n\r";

function skipWs(s, i) {
	while (i < s.length && WS.includes(s[i])) i++;
	return i;
}

function skipString(s, i) {
	for (i++; i < s.length; i++) {
		if (s[i] === "\\") i++;
		else if (s[i] === '"') return i + 1;
	}
	return -1;
}

function skipValue(s, i) {
	if (s[i] === '"') return skipString(s, i);
	if (s[i] === "{" || s[i] === "[") {
		let depth = 0;
		while (i < s.length) {
			const c = s[i];
			if (c === '"') {
				i = skipString(s, i);
				if (i < 0) return -1;
				continue;
			}
			if (c === "{" || c === "[") depth++;
			else if (c === "}" || c === "]") {
				depth--;
				if (depth === 0) return i + 1;
			}
			i++;
		}
		return -1;
	}
	let j = i;
	while (j < s.length && !",}]".includes(s[j]) && !WS.includes(s[j])) j++;
	return j > i ? j : -1;
}

/**
 * The text of member `key` of the object `text` holds, exactly as it came
 * (spacing, key order, escapes, number spelling), or undefined. `text` has to
 * be valid JSON already. The relay forwards `d` byte for byte, never parsed
 * and re-serialized. A repeated key gives its last value, as JSON.parse does.
 */
export function rawMember(text, key) {
	let i = skipWs(text, 0);
	if (text[i] !== "{") return undefined;
	i = skipWs(text, i + 1);
	let found;
	while (i < text.length && text[i] !== "}") {
		const keyEnd = skipString(text, i);
		if (keyEnd < 0) return undefined;
		const name = JSON.parse(text.slice(i, keyEnd));
		i = skipWs(text, keyEnd);
		if (text[i] !== ":") return undefined;
		i = skipWs(text, i + 1);
		const valueEnd = skipValue(text, i);
		if (valueEnd < 0) return undefined;
		if (name === key) found = text.slice(i, valueEnd);
		i = skipWs(text, valueEnd);
		if (text[i] === ",") i = skipWs(text, i + 1);
	}
	return found;
}

/** The frames the relay writes itself. Peer ids need no escaping (validPeer). */
export const frame = {
	welcome: (user, peer, peers) => JSON.stringify({ t: "welcome", user, peer, peers }),
	join: (peer) => `{"t":"join","peer":"${peer}"}`,
	leave: (peer) => `{"t":"leave","peer":"${peer}"}`,
	error: (code, message) => JSON.stringify({ t: "error", code, message }),
	msg: (from, rawD) => `{"t":"msg","from":"${from}","d":${rawD}}`,
};

/** Token bucket: `burst` frames at once, refilled at `perSec`. */
export class Bucket {
	constructor(burst, perSec, now) {
		this.tokens = burst;
		this.burst = burst;
		this.perSec = perSec;
		this.at = now;
	}

	take(now) {
		const waited = Math.max(0, now - this.at) / 1000;
		this.at = now;
		this.tokens = Math.min(this.tokens + waited * this.perSec, this.burst);
		if (this.tokens >= 1) {
			this.tokens -= 1;
			return true;
		}
		return false;
	}
}

/** The database's `/rpc` for any sp00ky DB URL form (ws, wss, http, https; with or without `/rpc`). */
export function rpcUrl(raw) {
	const m = /^([a-z]+):\/\/(.*)$/i.exec(String(raw ?? "").trim());
	if (!m) throw new Error(`\`${raw}\` is not a database URL, expected ws://, wss://, http:// or https://`);
	const scheme = { ws: "http", http: "http", wss: "https", https: "https" }[m[1].toLowerCase()];
	if (!scheme) throw new Error(`unsupported database URL scheme \`${m[1]}\``);
	let rest = m[2].replace(/\/+$/, "");
	if (rest.endsWith("/rpc")) rest = rest.slice(0, -4).replace(/\/+$/, "");
	if (!rest || rest.startsWith("/")) throw new Error(`\`${raw}\` has no host`);
	return `${scheme}://${rest}/rpc`;
}

export const AUTH_QUERY =
	'{"id":1,"method":"query","params":["RETURN [$auth.id, session::ns(), session::db()];",{}]}';

/**
 * The user an answer to AUTH_QUERY names, as `{ user }`, or `{ error }`:
 * `unauthorized` only when the database itself said no, `unavailable` (with a
 * `why` for the log) when the answer could not be had. A token of another
 * namespace or database is refused: SurrealDB takes those from the token, not
 * from the headers. Same rules as apps/relay `parse_auth_response`.
 */
export function parseAuthResponse(status, body, ns, db) {
	if (status === 401 || status === 403) return { error: "unauthorized" };
	if (status < 200 || status >= 300) return { error: "unavailable", why: `the database answered HTTP ${status}` };
	let parsed;
	try {
		parsed = JSON.parse(body);
	} catch {
		return { error: "unavailable", why: "the database answer is not JSON" };
	}
	if (parsed && typeof parsed === "object" && !Array.isArray(parsed) && "error" in parsed) {
		return { error: "unauthorized" };
	}
	const statement = Array.isArray(parsed?.result) ? parsed.result[0] : undefined;
	if (statement === undefined) return { error: "unavailable", why: "the database answer has no result" };
	if (statement?.status !== "OK") return { error: "unauthorized" };
	const result = statement.result;
	if (!Array.isArray(result) || result.length !== 3) return { error: "unauthorized" };
	const [user, sessionNs, sessionDb] = result;
	if (typeof user !== "string" || user === "") return { error: "unauthorized" };
	if (sessionNs !== ns || sessionDb !== db) {
		return { error: "unauthorized", why: "a token of another database" };
	}
	return { user };
}

/** Whether a browser on `origin` may upgrade. Empty list: anyone; no Origin: a native client. */
export function originAllowed(allowed, origin) {
	if (!allowed.length || origin == null) return true;
	const o = origin.replace(/\/+$/, "").toLowerCase();
	return allowed.some((entry) => entry.trim().replace(/\/+$/, "").toLowerCase() === o);
}

/** Allowed origins from the comma separated `SPKY_RELAY_ALLOWED_ORIGINS`. */
export function allowedOrigins(raw) {
	return String(raw ?? "")
		.split(",")
		.map((s) => s.trim())
		.filter(Boolean);
}

/** Whether `text` is more than `max` bytes of UTF-8 (a UTF-16 unit is 1 to 3 bytes). */
export function overLimit(text, max) {
	if (text.length > max) return true;
	if (text.length * 3 <= max) return false;
	return new TextEncoder().encode(text).length > max;
}

function attachment(ws) {
	try {
		return ws.deserializeAttachment() ?? null;
	} catch {
		return null;
	}
}

function attach(ws, a) {
	try {
		ws.serializeAttachment(a);
	} catch {
		// A socket that is already gone has nothing to keep.
	}
}

function send(ws, text) {
	try {
		ws.send(text);
	} catch {
		// Closed under us: its close event cleans up.
	}
}

/** Close codes. No status (1005) cannot be sent, so a normal close stands in. */
const CLOSE_NORMAL = 1000;
const CLOSE_TOO_BIG = 1009;

/**
 * The rooms of one project.
 *
 * - `verify(token)` resolves to `{ user }` or `{ error: "unauthorized" | "unavailable", why? }`.
 * - `sockets()` lists every accepted socket (`ctx.getWebSockets()`).
 * - `pingedAt(ws)` is when the runtime last answered its `{"t":"ping"}` (ms), 0 if never.
 *
 * Every method that changes when something is next due returns true, so the
 * caller re-arms its alarm (`tick()` says when).
 */
export class RelayCore {
	constructor({ verify, sockets, pingedAt = () => 0, now = () => Date.now(), limits = {}, log = () => {} }) {
		this.limits = { ...DEFAULTS, ...limits };
		this.verify = verify;
		this.sockets = sockets;
		this.pingedAt = pingedAt;
		this.now = now;
		this.log = log;
		/** user -> Map(peer -> ws) */
		this.rooms = new Map();
		/** ws -> { bucket, dropped } (memory only: a woken object starts every bucket full) */
		this.rates = new WeakMap();
		/** ws -> frames that came while its hello was being checked */
		this.pending = new WeakMap();
		this.nextConn = 1;
	}

	/** Rebuild the rooms from the sockets after a wake. */
	restore(sockets) {
		for (const ws of sockets) {
			const a = attachment(ws);
			if (!a) continue;
			if (a.conn >= this.nextConn) this.nextConn = a.conn + 1;
			if (a.state === "joined") this.room(a.user).set(a.peer, ws);
		}
	}

	room(user) {
		let room = this.rooms.get(user);
		if (!room) this.rooms.set(user, (room = new Map()));
		return room;
	}

	/** A socket was just accepted: it owes its hello within helloTimeoutMs. */
	accept(ws) {
		attach(ws, { state: "hello", conn: this.nextConn++, opened: this.now() });
		return true;
	}

	/** One frame from a socket. Resolves to true when its timers changed (it joined). */
	async message(ws, data) {
		const a = attachment(ws);
		if (!a || a.state === "closed") return false;
		if (typeof data !== "string") {
			this.fail(ws, a, "bad_request", "binary frames are not part of the protocol");
			return false;
		}
		if (overLimit(data, this.limits.maxFrameBytes)) {
			// As in apps/relay: a frame over the limit closes without an error frame.
			this.drop(ws, a, CLOSE_TOO_BIG, "frame too large");
			return false;
		}
		if (a.state === "hello") return this.hello(ws, a, data);
		if (a.state === "verifying") {
			const queue = this.pending.get(ws) ?? [];
			if (queue.length >= this.limits.maxPending) {
				this.fail(ws, a, "rate_limited", "too many frames");
				return false;
			}
			queue.push(data);
			this.pending.set(ws, queue);
			return false;
		}
		this.member(ws, a, data);
		return false;
	}

	/** The socket closed or failed. */
	close(ws) {
		const a = attachment(ws);
		if (a) this.leave(ws, a);
	}

	/**
	 * Close what is overdue (a missing hello, an over-long session, a silent
	 * socket) and return when the next thing is due, or null with nothing to do.
	 */
	tick() {
		const now = this.now();
		const l = this.limits;
		let next = null;
		const due = (t) => {
			if (next === null || t < next) next = t;
		};
		for (const ws of this.sockets()) {
			const a = attachment(ws);
			if (!a || a.state === "closed") continue;
			if (a.state === "hello") {
				const deadline = a.opened + l.helloTimeoutMs;
				if (now >= deadline) this.fail(ws, a, "bad_request", "no hello in time");
				else due(deadline);
				continue;
			}
			if (a.state !== "joined") continue;
			const sessionEnd = a.joined + l.sessionMaxMs;
			if (now >= sessionEnd) {
				this.fail(ws, a, "reauth", "session too old, reconnect with a fresh token");
				continue;
			}
			const heard = Math.max(a.heard ?? a.joined, this.pingedAt(ws) || 0);
			const idleEnd = heard + l.idleTimeoutMs;
			if (now >= idleEnd) {
				// An idle close has no error frame, only the Close.
				this.drop(ws, a, CLOSE_NORMAL, "idle");
				continue;
			}
			due(Math.min(sessionEnd, idleEnd));
		}
		return next;
	}

	async hello(ws, a, text) {
		const h = parseHello(text);
		if (h.error) {
			this.fail(ws, a, "bad_request", h.error);
			return false;
		}
		a.state = "verifying";
		attach(ws, a);
		let result;
		if (!plausibleToken(h.token)) {
			result = { error: "unauthorized" };
		} else {
			try {
				result = await this.verify(h.token);
			} catch (e) {
				result = { error: "unavailable", why: String(e?.message ?? e) };
			}
		}
		const still = attachment(ws);
		if (!still || still.state !== "verifying") return false;
		if (result?.error === "unavailable") {
			this.log("warn", "could not verify a token", { why: result.why });
			this.fail(ws, still, "unavailable", "the session could not be checked, try again");
			return false;
		}
		if (result?.error || typeof result?.user !== "string" || result.user === "") {
			if (result?.why) this.log("warn", "refused a token", { why: result.why });
			this.fail(ws, still, "unauthorized", "the token belongs to no user");
			return false;
		}
		if (!this.join(ws, still, result.user, h.peer)) return false;
		const queued = this.pending.get(ws) ?? [];
		this.pending.delete(ws);
		for (const text of queued) {
			const now = attachment(ws);
			if (!now || now.state !== "joined") break;
			this.member(ws, now, text);
		}
		return true;
	}

	join(ws, a, user, peer) {
		const room = this.room(user);
		if (!room.has(peer) && room.size >= this.limits.maxRoomPeers) {
			if (room.size === 0) this.rooms.delete(user);
			this.fail(ws, a, "room_full", "the room is full");
			return false;
		}
		const peers = [...room.keys()].filter((p) => p !== peer).sort();
		// Before anyone else hears of it, so the welcome is always the first frame.
		send(ws, frame.welcome(user, peer, peers));
		const old = room.get(peer);
		room.set(peer, ws);
		const t = this.now();
		Object.assign(a, { state: "joined", user, peer, joined: t, heard: t });
		attach(ws, a);
		this.rates.set(ws, { bucket: new Bucket(this.limits.rateBurst, this.limits.ratePerSec, t), dropped: 0 });
		if (old && old !== ws) {
			// Same peer id again: the new connection takes the seat, and the
			// others hear that the peer left and came back (apps/relay `join`).
			const oa = attachment(old);
			if (oa) this.fail(old, oa, "replaced", "another connection took this peer id");
			const left = frame.leave(peer);
			for (const [p, m] of room) if (p !== peer) send(m, left);
		}
		const joined = frame.join(peer);
		for (const [p, m] of room) if (p !== peer) send(m, joined);
		this.log("debug", "joined", { user, peer });
		return true;
	}

	member(ws, a, text) {
		const now = this.now();
		// The attachment is written at most every 5 s for the idle check.
		if (now - (a.heard ?? 0) > 5000) {
			a.heard = now;
			attach(ws, a);
		}
		const rate = this.rates.get(ws) ?? { bucket: new Bucket(this.limits.rateBurst, this.limits.ratePerSec, now), dropped: 0 };
		this.rates.set(ws, rate);
		if (!rate.bucket.take(now)) {
			rate.dropped++;
			if (rate.dropped >= this.limits.rateDropLimit) this.fail(ws, a, "rate_limited", "too many frames");
			return;
		}
		rate.dropped = 0;
		const f = parseClientFrame(text);
		if (!f) return this.fail(ws, a, "bad_request", "not a protocol frame");
		switch (f.t) {
			case "msg": {
				if (!Object.hasOwn(f, "d")) return this.fail(ws, a, "bad_request", "a msg needs a d");
				const to = f.to;
				if (to != null && !(Array.isArray(to) && to.every((p) => typeof p === "string"))) {
					return this.fail(ws, a, "bad_request", "not a protocol frame");
				}
				const raw = rawMember(text, "d");
				if (raw === undefined) return this.fail(ws, a, "bad_request", "not a protocol frame");
				const room = this.rooms.get(a.user);
				// A replaced connection may not send any more: its peer id is its successor's.
				if (!room || attachment(room.get(a.peer))?.conn !== a.conn) return;
				const out = frame.msg(a.peer, raw);
				if (to == null) {
					for (const [p, m] of room) if (p !== a.peer) send(m, out);
				} else {
					for (const p of new Set(to)) {
						if (p === a.peer) continue;
						const m = room.get(p);
						if (m) send(m, out);
					}
				}
				return;
			}
			case "ping":
				// Answered here only when it is not byte for byte PING (the
				// runtime answers that one without waking the object).
				return send(ws, PONG);
			case "hello":
				return this.fail(ws, a, "bad_request", "hello is only valid as the first frame");
			default:
				return this.fail(ws, a, "bad_request", "unknown frame type");
		}
	}

	/** Free the socket's seat, telling the others, unless a newer connection took it. */
	leave(ws, a) {
		if (a.state === "joined") {
			const room = this.rooms.get(a.user);
			const seat = room?.get(a.peer);
			if (seat && attachment(seat)?.conn === a.conn) {
				room.delete(a.peer);
				const left = frame.leave(a.peer);
				for (const m of room.values()) send(m, left);
				this.log("debug", "left", { user: a.user, peer: a.peer });
			}
			if (room && room.size === 0) this.rooms.delete(a.user);
		}
		this.pending.delete(ws);
		a.state = "closed";
		attach(ws, a);
	}

	/** An error frame, then close. Every error frame is the last on its connection. */
	fail(ws, a, code, message) {
		this.leave(ws, a);
		send(ws, frame.error(code, message));
		try {
			ws.close(CLOSE_NORMAL, code);
		} catch {
			// Already closing.
		}
	}

	/** Close without an error frame (oversize frame, idle). */
	drop(ws, a, code, reason) {
		this.leave(ws, a);
		try {
			ws.close(code, reason);
		} catch {
			// Already closing.
		}
	}
}

/** The DB check of a hello against the project's database (apps/relay `SurrealVerifier`). */
export function surrealVerifier({ url, ns, db, fetch: fetchFn = fetch, timeoutMs = 10_000 }) {
	const endpoint = rpcUrl(url);
	return async (token) => {
		let res;
		try {
			res = await fetchFn(endpoint, {
				method: "POST",
				headers: {
					Authorization: `Bearer ${token}`,
					"surreal-ns": ns,
					"surreal-db": db,
					Accept: "application/json",
					"Content-Type": "application/json",
				},
				body: AUTH_QUERY,
				signal: AbortSignal.timeout(timeoutMs),
			});
		} catch (e) {
			return { error: "unavailable", why: String(e?.message ?? e) };
		}
		let body;
		try {
			body = await res.text();
		} catch (e) {
			return { error: "unavailable", why: String(e?.message ?? e) };
		}
		return parseAuthResponse(res.status, body, ns, db);
	};
}
