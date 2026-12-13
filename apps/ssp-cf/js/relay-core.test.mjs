import { test } from "node:test";
import assert from "node:assert/strict";
import {
	Bucket,
	DEFAULTS,
	RelayCore,
	allowedOrigins,
	originAllowed,
	overLimit,
	parseAuthResponse,
	parseHello,
	rawMember,
	rpcUrl,
	surrealVerifier,
	validPeer,
} from "./relay-core.mjs";

/** A socket as the hibernation API hands it over: send, close and an attachment. */
class FakeSocket {
	constructor() {
		this.sent = [];
		this.closed = null;
		this.att = null;
	}
	send(text) {
		if (this.closed) throw new Error("closed");
		this.sent.push(text);
	}
	close(code, reason) {
		this.closed ??= { code, reason };
	}
	serializeAttachment(a) {
		this.att = structuredClone(a);
	}
	deserializeAttachment() {
		return this.att === null ? null : structuredClone(this.att);
	}
	frames() {
		return this.sent.map((s) => JSON.parse(s));
	}
	last() {
		return JSON.parse(this.sent.at(-1));
	}
}

function harness({ limits, verify, users = { "tok-a": "user:a", "tok-b": "user:b" } } = {}) {
	let t = 1_000_000;
	const sockets = new Set();
	const verified = [];
	const pinged = new Map();
	const core = new RelayCore({
		verify:
			verify ??
			(async (token) => {
				verified.push(token);
				return users[token] ? { user: users[token] } : { error: "unauthorized" };
			}),
		sockets: () => [...sockets].filter((s) => !s.closed),
		pingedAt: (ws) => pinged.get(ws) ?? 0,
		now: () => t,
		limits,
	});
	const connect = () => {
		const ws = new FakeSocket();
		sockets.add(ws);
		core.accept(ws);
		return ws;
	};
	const hello = (ws, token, peer) => core.message(ws, JSON.stringify({ t: "hello", v: 1, token, peer }));
	const member = async (token, peer) => {
		const ws = connect();
		await hello(ws, token, peer);
		return ws;
	};
	return { core, sockets, verified, pinged, connect, hello, member, advance: (ms) => (t += ms), now: () => t };
}

test("peer ids and hellos are checked like apps/relay", () => {
	assert.ok(validPeer("a") && validPeer("Tab_1-x") && validPeer("a".repeat(64)));
	for (const bad of ["", "a".repeat(65), "a b", 'a"b', "pé", 5, null]) assert.ok(!validPeer(bad), String(bad));
	assert.deepEqual(parseHello('{"t":"hello","v":1,"token":"tok","peer":"p1","client":"web"}'), { token: "tok", peer: "p1" });
	for (const bad of [
		"",
		"nope",
		"[]",
		'{"v":1,"token":"tok","peer":"p1"}',
		'{"t":"msg","d":1}',
		'{"t":"hello","v":2,"token":"tok","peer":"p1"}',
		'{"t":"hello","v":1,"peer":"p1"}',
		'{"t":"hello","v":1,"token":"tok","peer":"a b"}',
	]) {
		assert.ok(parseHello(bad).error, bad);
	}
});

test("rawMember returns a value exactly as sent", () => {
	assert.equal(rawMember('{"t":"msg","d":{"a" : [1.0, "}\\"{", null]}}', "d"), '{"a" : [1.0, "}\\"{", null]}');
	assert.equal(rawMember('{ "d" : 1.50e3 , "t":"msg"}', "d"), "1.50e3");
	assert.equal(rawMember('{"t":"msg","d":null}', "d"), "null");
	assert.equal(rawMember('{"t":"msg","d":"x\\u0041"}', "d"), '"x\\u0041"');
	assert.equal(rawMember('{"\\u0064":true,"t":"msg"}', "d"), "true", "an escaped key is still d");
	assert.equal(rawMember('{"d":1,"d":2}', "d"), "2", "the last of a repeated key, as JSON.parse");
	assert.equal(rawMember('{"t":"msg"}', "d"), undefined);
});

test("a welcome comes first, sorted, and the others hear the join", async () => {
	const h = harness();
	const b = await h.member("tok-a", "b");
	const a = await h.member("tok-a", "a");
	const c = await h.member("tok-a", "c");
	assert.deepEqual(c.frames()[0], { t: "welcome", user: "user:a", peer: "c", peers: ["a", "b"] });
	assert.deepEqual(b.frames(), [
		{ t: "welcome", user: "user:a", peer: "b", peers: [] },
		{ t: "join", peer: "a" },
		{ t: "join", peer: "c" },
	]);
	assert.deepEqual(a.frames().at(-1), { t: "join", peer: "c" });
});

test("msg is forwarded byte for byte to the named peers, never back", async () => {
	const h = harness();
	const a = await h.member("tok-a", "a");
	const b = await h.member("tok-a", "b");
	const c = await h.member("tok-a", "c");
	const other = await h.member("tok-b", "x");
	for (const ws of [a, b, c, other]) ws.sent.length = 0;

	await h.core.message(a, '{"t":"msg","d":{"k" : 1.0}}');
	assert.deepEqual(b.sent, ['{"t":"msg","from":"a","d":{"k" : 1.0}}']);
	assert.deepEqual(c.sent, ['{"t":"msg","from":"a","d":{"k" : 1.0}}']);
	assert.deepEqual(a.sent, [], "never to the sender");
	assert.deepEqual(other.sent, [], "never to another user's room");

	b.sent.length = c.sent.length = 0;
	await h.core.message(a, '{"t":"msg","to":["c","c","a","nobody"],"d":null}');
	assert.deepEqual(c.sent, ['{"t":"msg","from":"a","d":null}'], "named twice, once");
	assert.deepEqual(b.sent, []);
	assert.deepEqual(a.sent, [], "naming itself does not echo");

	await h.core.message(a, '{"t":"msg","to":[],"d":1}');
	assert.deepEqual(b.sent, [], "an empty list is nobody");
});

test("a closed member leaves, and an empty room is gone", async () => {
	const h = harness();
	const a = await h.member("tok-a", "a");
	const b = await h.member("tok-a", "b");
	a.close(1000, "");
	h.core.close(a);
	assert.deepEqual(b.last(), { t: "leave", peer: "a" });
	b.close(1000, "");
	h.core.close(b);
	assert.equal(h.core.rooms.size, 0);
});

test("the same peer id replaces the old connection", async () => {
	const h = harness();
	const old = await h.member("tok-a", "p");
	const other = await h.member("tok-a", "o");
	other.sent.length = 0;
	const fresh = await h.member("tok-a", "p");
	assert.equal(old.last().code, "replaced");
	assert.ok(old.closed);
	assert.deepEqual(other.frames(), [
		{ t: "leave", peer: "p" },
		{ t: "join", peer: "p" },
	]);
	// The old socket's close event must not free its successor's seat.
	h.core.close(old);
	other.sent.length = 0;
	await h.core.message(other, '{"t":"msg","d":1}');
	assert.deepEqual(fresh.sent.at(-1), '{"t":"msg","from":"o","d":1}');
	// And it cannot send any more.
	fresh.sent.length = 0;
	await h.core.message(old, '{"t":"msg","d":2}');
	assert.deepEqual(fresh.sent, []);
});

test("a full room refuses a new member but not a replacement", async () => {
	const h = harness({ limits: { maxRoomPeers: 2 } });
	await h.member("tok-a", "a");
	await h.member("tok-a", "b");
	const third = await h.member("tok-a", "c");
	assert.equal(third.last().code, "room_full");
	assert.ok(third.closed);
	const again = await h.member("tok-a", "b");
	assert.equal(again.frames()[0].t, "welcome");
});

test("refused hellos: bad requests, bad tokens, an unreachable database", async () => {
	const h = harness();
	const notHello = h.connect();
	await h.core.message(notHello, '{"t":"msg","d":1}');
	assert.deepEqual([notHello.last().code, !!notHello.closed], ["bad_request", true]);

	const binary = h.connect();
	await h.core.message(binary, new ArrayBuffer(2));
	assert.equal(binary.last().code, "bad_request");

	const bad = await h.member("tok-nobody", "p");
	assert.equal(bad.last().code, "unauthorized");

	const implausible = await h.member("has space", "p");
	assert.equal(implausible.last().code, "unauthorized");
	assert.ok(!h.verified.includes("has space"), "not worth a round trip");

	const down = harness({ verify: async () => ({ error: "unavailable", why: "timeout" }) });
	const ws = await down.member("tok-a", "p");
	assert.equal(ws.last().code, "unavailable");

	const joined = await h.member("tok-a", "p");
	await h.core.message(joined, '{"t":"hello","v":1,"token":"tok-a","peer":"p"}');
	assert.equal(joined.last().code, "bad_request", "hello after the welcome");

	const noD = await h.member("tok-a", "q");
	await h.core.message(noD, '{"t":"msg"}');
	assert.equal(noD.last().code, "bad_request");

	const badTo = await h.member("tok-a", "r");
	await h.core.message(badTo, '{"t":"msg","to":"x","d":1}');
	assert.equal(badTo.last().code, "bad_request");
});

test("frames queued during verification are forwarded after the join", async () => {
	const users = { "tok-a": "user:a" };
	let release;
	let slow = false;
	const h = harness({
		verify: (token) =>
			slow ? new Promise((r) => (release = () => r({ user: users[token] }))) : Promise.resolve({ user: users[token] }),
	});
	const b = await h.member("tok-a", "b");
	slow = true;
	const a = h.connect();
	const joining = h.hello(a, "tok-a", "a");
	await h.core.message(a, '{"t":"msg","d":"early"}');
	release();
	await joining;
	assert.deepEqual(a.frames()[0].t, "welcome");
	assert.deepEqual(b.sent.slice(-2), ['{"t":"join","peer":"a"}', '{"t":"msg","from":"a","d":"early"}']);
});

test("a frame over the limit closes without an error frame", async () => {
	const h = harness({ limits: { maxFrameBytes: 100 } });
	const a = await h.member("tok-a", "a");
	const before = a.sent.length;
	await h.core.message(a, `{"t":"msg","d":"${"x".repeat(200)}"}`);
	assert.equal(a.sent.length, before);
	assert.equal(a.closed.code, 1009);
	assert.ok(overLimit("é".repeat(60), 100) && !overLimit("é".repeat(40), 100));
});

test("the rate limit drops frames, then closes", async () => {
	const h = harness({ limits: { rateBurst: 2, ratePerSec: 0, rateDropLimit: 3 } });
	const a = await h.member("tok-a", "a");
	const b = await h.member("tok-a", "b");
	b.sent.length = 0;
	for (let i = 0; i < 4; i++) await h.core.message(a, `{"t":"msg","d":${i}}`);
	assert.equal(b.sent.length, 2, "the burst, then drops");
	assert.ok(!a.closed);
	await h.core.message(a, '{"t":"msg","d":9}');
	assert.equal(a.last().code, "rate_limited");
});

test("the alarm closes a late hello, an old session and a silent socket", async () => {
	const h = harness();
	const late = h.connect();
	assert.equal(h.core.tick(), h.now() + DEFAULTS.helloTimeoutMs);
	h.advance(DEFAULTS.helloTimeoutMs);
	h.core.tick();
	assert.equal(late.last().code, "bad_request");

	const silent = await h.member("tok-a", "s");
	const pinging = await h.member("tok-a", "p");
	h.advance(DEFAULTS.idleTimeoutMs - 1000);
	h.pinged.set(pinging, h.now());
	h.advance(1000);
	h.core.tick();
	assert.ok(silent.closed && !silent.sent.some((s) => s.includes('"error"')), "an idle close has no error frame");
	assert.ok(!pinging.closed, "the runtime's ping answers count as heard");

	h.pinged.set(pinging, h.now() + DEFAULTS.sessionMaxMs);
	h.advance(DEFAULTS.sessionMaxMs);
	h.core.tick();
	assert.equal(pinging.last().code, "reauth");
	assert.equal(h.core.tick(), null, "nothing left to do");
});

test("a woken object rebuilds its rooms from the sockets", async () => {
	const h = harness();
	const a = await h.member("tok-a", "a");
	const b = await h.member("tok-a", "b");
	b.sent.length = 0;
	const woken = new RelayCore({ verify: async () => ({ error: "unauthorized" }), sockets: () => [a, b] });
	woken.restore([a, b]);
	await woken.message(a, '{"t":"msg","d":1}');
	assert.deepEqual(b.sent, ['{"t":"msg","from":"a","d":1}']);
	const c = new FakeSocket();
	woken.accept(c);
	assert.ok(c.deserializeAttachment().conn > a.deserializeAttachment().conn, "connection ids keep counting up");
});

test("a ping that is not byte for byte the runtime's is answered here", async () => {
	const h = harness();
	const a = await h.member("tok-a", "a");
	await h.core.message(a, '{ "t" : "ping" }');
	assert.equal(a.sent.at(-1), '{"t":"pong"}');
});

test("auth answers: the database decides, another database is refused", () => {
	const ok = JSON.stringify({ result: [{ status: "OK", result: ["user:a", "main", "main"] }] });
	assert.deepEqual(parseAuthResponse(200, ok, "main", "main"), { user: "user:a" });
	assert.equal(parseAuthResponse(200, ok, "main", "other").error, "unauthorized");
	assert.equal(parseAuthResponse(401, "", "main", "main").error, "unauthorized");
	assert.equal(parseAuthResponse(500, "", "main", "main").error, "unavailable");
	assert.equal(parseAuthResponse(200, "<html>", "main", "main").error, "unavailable");
	assert.equal(parseAuthResponse(200, '{"error":{"code":-32000}}', "main", "main").error, "unauthorized");
	assert.equal(parseAuthResponse(200, '{"result":[]}', "main", "main").error, "unavailable");
	assert.equal(parseAuthResponse(200, JSON.stringify({ result: [{ status: "ERR" }] }), "main", "main").error, "unauthorized");
	const anon = JSON.stringify({ result: [{ status: "OK", result: [null, "main", "main"] }] });
	assert.equal(parseAuthResponse(200, anon, "main", "main").error, "unauthorized");
});

test("the verifier asks the database as the caller", async () => {
	let seen;
	const verify = surrealVerifier({
		url: "wss://demo-db.stg.spky.cloud/rpc",
		ns: "main",
		db: "main",
		fetch: async (url, init) => {
			seen = { url, init };
			return new Response(JSON.stringify({ result: [{ status: "OK", result: ["user:a", "main", "main"] }] }));
		},
	});
	assert.deepEqual(await verify("tok"), { user: "user:a" });
	assert.equal(seen.url, "https://demo-db.stg.spky.cloud/rpc");
	assert.equal(seen.init.headers.Authorization, "Bearer tok");
	assert.equal(seen.init.headers["surreal-ns"], "main");
	const failing = surrealVerifier({ url: "https://x", ns: "n", db: "d", fetch: async () => { throw new Error("down"); } });
	assert.equal((await failing("tok")).error, "unavailable");
});

test("database URL forms and origins", () => {
	assert.equal(rpcUrl("ws://127.0.0.1:8000"), "http://127.0.0.1:8000/rpc");
	assert.equal(rpcUrl("wss://h/rpc/"), "https://h/rpc");
	assert.equal(rpcUrl("https://h/"), "https://h/rpc");
	assert.throws(() => rpcUrl("ftp://h"));
	assert.throws(() => rpcUrl("h"));
	assert.ok(originAllowed([], "https://evil.example"));
	assert.ok(originAllowed(["https://app.example/"], "https://APP.example"));
	assert.ok(!originAllowed(["https://app.example"], "https://evil.example"));
	assert.ok(originAllowed(["https://app.example"], null), "a native client sends no Origin");
	assert.deepEqual(allowedOrigins(" a , ,b"), ["a", "b"]);
});

test("the bucket refills at its rate", () => {
	const b = new Bucket(2, 1, 0);
	assert.ok(b.take(0) && b.take(0) && !b.take(0));
	assert.ok(b.take(1000), "one second refills one frame");
});
