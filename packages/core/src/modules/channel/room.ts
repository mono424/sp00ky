import type { Logger } from '../../services/logger/index';
import type { ChannelTransport, ChannelTransportFactory, ChannelWire, TransportHooks } from './index';
import { webrtcTransport, type Signal, type SignalKind } from './webrtc';
import { PART_PACE_MS, packWide, unpackWide, utf8Bytes, widePart, wideSupported, WideInbox, WHOLE_MAX_BYTES } from './wide';

/**
 * The link between the browsers of one user.
 *
 * Every browser keeps one socket to the room relay (`sp00ky-relay`, see
 * `apps/relay`). The relay proves the user from the session token, puts the
 * socket into that user's room and forwards what the members send each
 * other without reading it. So a message is there after one hop to the relay
 * and one back, whatever network each device sits in, and nothing waits for
 * a connection to be negotiated.
 *
 * Two browsers alone in a room also open a WebRTC data channel to each other
 * (its offer and answer travel through the relay) and use it while it is up:
 * on one network that is a millisecond instead of a trip to the relay. A
 * third browser joining ends that, and everybody talks through the room.
 *
 * A message too big for one frame of the relay goes compressed and in parts
 * (`wide.ts`), and those behind it wait their turn, so a browser hears them
 * in the order they were written. Big ones also keep a distance to each other
 * (`PART_PACE_MS`). One that still waits is replaced by a later one with its
 * key, and small ones pass it: such a message is an update, and which of two
 * updates of a field stands is decided by their clocks, not by their order.
 *
 * Nothing here is kept or retried: a message lost on the way is one the
 * normal sync delivers a moment later.
 */

/** A browser in the room, by the id it joined with. */
export type RoomPeer = string;

export interface RoomLinkHooks {
  /** Who this browser is, or null while signed out. */
  self(): { user: string; peer: RoomPeer } | null;
  onPeer(peer: RoomPeer, up: boolean): void;
  onMessage(from: RoomPeer, data: unknown): void;
  onStatus(status: 'connecting' | 'connected' | 'failed'): void;
}

export interface RoomLink {
  /**
   * Send to these browsers of the room, or (`null`) to all of them. Fire and
   * forget. With `key`, a big message that still waits when a later one with
   * the same key comes is not sent at all (see `supersedeKey`).
   */
  send(to: ReadonlyArray<RoomPeer> | null, data: unknown, key?: string): void;
  close(): void;
}

export type RoomLinkFactory = (hooks: RoomLinkHooks) => RoomLink;

export interface RoomLinkOptions {
  /** The relay's WebSocket address. */
  url: string;
  /** The session token the relay proves the user with; null while there is none. */
  token: () => string | null;
  /** `false`: never open the direct link. */
  direct?: boolean;
  iceServers?: RTCIceServer[];
  logger?: Pick<Logger, 'debug' | 'warn'>;
  /** Injectable for tests and non-browser runtimes. */
  WebSocket?: typeof WebSocket;
  RTCPeerConnection?: typeof RTCPeerConnection;
}

const PROTOCOL = 1;
const RETRY_BASE_MS = 500;
const RETRY_MAX_MS = 30_000;
/** After a refusal that a retry will not fix soon (not signed in at the relay, room full). */
const RETRY_REFUSED_MS = 30_000;
const BEAT_MS = 20_000;

/** Bytes the socket may still hold back before another big message is added to them. */
const BACKLOG_BYTES = 64 * 1024;
const BACKLOG_WAIT_MS = 50;

/** A message that could not go at once. */
interface Waiting {
  readonly to: ReadonlyArray<RoomPeer>;
  readonly data: unknown;
  /** The message as text when it is too big for one frame, else null. */
  readonly wide: string | null;
  /** Set for a big update: later ones replace it, small ones pass it. */
  readonly key: string | null;
}

const SIGNAL_KINDS: ReadonlySet<string> = new Set<SignalKind>(['hello', 'offer', 'answer', 'ice']);

/**
 * Two spellings of one record id. The database prints a key the way it would
 * have to be written (`user:⟨a-b⟩`, backticks, or `user:u'0190…'` for a
 * uuid), the client keeps it bare (`user:a-b`): the wrapping is not part of
 * who it is. Verified against SurrealDB 4.0.1.
 */
const bareId = (id: string): string => {
  const at = id.indexOf(':');
  return id.slice(0, at + 1) + id.slice(at + 1).replace(/^u(?=['"])/, '').replace(/[⟨⟩`'"]/g, '');
};

export const sameUser = (a: string, b: string): boolean => bareId(a) === bareId(b);

/** Whether this runtime can hold a room link at all. */
export const roomSupported = (ws?: typeof WebSocket): boolean =>
  (ws ?? (globalThis as { WebSocket?: typeof WebSocket }).WebSocket) !== undefined;

export function roomLink(hooks: RoomLinkHooks, opts: RoomLinkOptions): RoomLink {
  const WS = opts.WebSocket ?? (globalThis as { WebSocket?: typeof WebSocket }).WebSocket;
  const log = opts.logger;
  const peers = new Set<RoomPeer>();
  /** Members the data channel to is open: they get their messages there. */
  const directOpen = new Set<RoomPeer>();
  let socket: WebSocket | null = null;
  let welcomed = false;
  let closed = false;
  let attempts = 0;
  let retry: ReturnType<typeof setTimeout> | null = null;
  let beat: ReturnType<typeof setInterval> | null = null;
  let awaitingPong = false;
  let onSignal: ((s: Signal) => void) | null = null;
  /** What waits for a big message to be packed, or for its own turn as one. */
  const waiting: Waiting[] = [];
  let pumping = false;
  /** When the next big message may go. */
  let wideAt = 0;
  let pace: ReturnType<typeof setTimeout> | null = null;
  let wideId = 0;
  /** Per member: the parts heard so far, and the message being unpacked. */
  const inboxes = new Map<RoomPeer, WideInbox>();
  const hearing = new Map<RoomPeer, Promise<void>>();

  const relay = (to: ReadonlyArray<RoomPeer> | null, d: unknown): void => {
    const ws = socket;
    if (!ws || !welcomed || ws.readyState !== 1) return;
    try {
      ws.send(JSON.stringify(to === null ? { t: 'msg', d } : { t: 'msg', to, d }));
    } catch (error) {
      log?.debug({ error, Category: 'sp00ky-client::channel' }, 'room send failed');
    }
  };

  /** One frame to the members named, over the direct link where it is up. */
  const deliver = (to: ReadonlyArray<RoomPeer> | null, data: unknown): void => {
    const self = hooks.self();
    const targets = to === null ? [...peers] : to.filter((p) => peers.has(p));
    const viaRelay: RoomPeer[] = [];
    for (const p of targets) {
      if (direct && self && directOpen.has(p)) direct.send({ user: self.user, peer: p }, data as ChannelWire);
      else viaRelay.push(p);
    }
    if (viaRelay.length > 0) relay(viaRelay.length === peers.size ? null : viaRelay, { m: data });
  };

  /** A message too big for one frame. The members are named now: who joins while it is packed was not meant. */
  const deliverWide = async (to: ReadonlyArray<RoomPeer>, text: string): Promise<void> => {
    if (!wideSupported()) {
      log?.debug({ size: text.length, Category: 'sp00ky-client::channel' }, 'message too big for the room, and nothing here to compress it');
      return;
    }
    const over = socket;
    const parts = await packWide(text, `${++wideId}`);
    if (closed || !welcomed || socket !== over) return;
    if (!parts) {
      log?.debug({ size: text.length, Category: 'sp00ky-client::channel' }, 'message too big for the room');
      return;
    }
    for (const part of parts) deliver(to, part);
    wideAt = Date.now() + parts.length * PART_PACE_MS;
  };

  /** How long the next big message has to wait. */
  const wideWait = (): number => {
    const backlog = (socket?.bufferedAmount ?? 0) > BACKLOG_BYTES ? BACKLOG_WAIT_MS : 0;
    return Math.max(backlog, wideAt - Date.now());
  };

  /** Nothing waits but big updates, which a small message may pass. */
  const mayPass = (): boolean => waiting.every((w) => w.key !== null);

  /** Send what waits, in order, until a big one has to wait for its time. */
  const pump = async (): Promise<void> => {
    if (pumping || pace) return;
    pumping = true;
    try {
      while (waiting.length > 0) {
        const wait = waiting[0].wide === null ? 0 : wideWait();
        if (wait > 0) {
          // Small ones behind nothing but big updates need not wait with them.
          const small = waiting.findIndex((w) => w.key === null);
          if (small > 0 && waiting[small].wide === null) {
            const [next] = waiting.splice(small, 1);
            deliver(next.to, next.data);
            continue;
          }
          pace = setTimeout(() => {
            pace = null;
            void pump();
          }, wait);
          return;
        }
        const next = waiting.shift()!;
        if (next.wide === null) deliver(next.to, next.data);
        else await deliverWide(next.to, next.wide);
      }
    } catch (error) {
      log?.debug({ error, Category: 'sp00ky-client::channel' }, 'room send failed');
    } finally {
      pumping = false;
    }
    if (waiting.length > 0) void pump();
  };

  /** What waited was meant for the socket that is gone. */
  const dropWaiting = (): void => {
    waiting.length = 0;
    if (pace) clearTimeout(pace);
    pace = null;
    wideAt = 0;
  };

  /** What a member sent: a message, or a part of a big one. */
  const heard = (from: RoomPeer, data: unknown): void => {
    const after = (job: () => void | Promise<void>): void => {
      const next = (hearing.get(from) ?? Promise.resolve()).then(job).catch((error: unknown) => {
        log?.debug({ error, Category: 'sp00ky-client::channel' }, 'room message failed');
      });
      hearing.set(from, next);
      void next.then(() => {
        if (hearing.get(from) === next) hearing.delete(from);
      });
    };
    const tell = (message: unknown): void => {
      if (!closed && peers.has(from)) hooks.onMessage(from, message);
    };
    if (data !== null && typeof data === 'object' && 'z' in data) {
      const part = widePart(data);
      if (!part) return;
      const inbox = inboxes.get(from) ?? new WideInbox();
      inboxes.set(from, inbox);
      const whole = inbox.add(part);
      if (whole === null) return;
      after(async () => {
        const message = await unpackWide(whole);
        if (message !== undefined) tell(message);
      });
    } else if (hearing.has(from)) after(() => tell(data));
    else tell(data);
  };

  // The direct link is the WebRTC transport the channels between users use,
  // with the relay as its signaling: both ends are members of one room, which
  // is what proves they are the same user.
  const direct: ChannelTransport | null =
    opts.direct === false
      ? null
      : webrtcTransport(
          {
            self: () => hooks.self(),
            onPeer: (ref, up) => {
              if (up) directOpen.add(ref.peer);
              else directOpen.delete(ref.peer);
            },
            onMessage: (ref, message) => {
              if (peers.has(ref.peer)) heard(ref.peer, message);
            },
            onStatus: () => {},
          },
          {
            signal: {
              send: async (s) => relay(s.toPeer === null ? null : [s.toPeer], { s: { kind: s.kind, payload: s.payload, toPeer: s.toPeer } }),
              listen: (_self, cb) => {
                onSignal = cb;
                return () => {
                  if (onSignal === cb) onSignal = null;
                };
              },
            },
            iceServers: opts.iceServers,
            logger: log,
            RTCPeerConnection: opts.RTCPeerConnection,
          }
        );

  /** The direct link is for two: wanted while there is exactly one other member. */
  const syncDirect = (): void => {
    const self = hooks.self();
    direct?.want(new Set(self && welcomed && peers.size === 1 ? [self.user] : []));
  };

  const stopBeat = (): void => {
    if (beat) clearInterval(beat);
    beat = null;
    awaitingPong = false;
  };

  const scheduleRetry = (delay: number): void => {
    if (closed || retry) return;
    retry = setTimeout(() => {
      retry = null;
      connect();
    }, delay);
  };

  /** The socket is gone: every member with it, and the direct link (it has nobody to prove its peer anymore). */
  const dropped = (delay?: number): void => {
    socket = null;
    stopBeat();
    dropWaiting();
    const was = [...peers];
    peers.clear();
    inboxes.clear();
    welcomed = false;
    syncDirect();
    for (const p of was) hooks.onPeer(p, false);
    if (closed) return;
    attempts++;
    hooks.onStatus(attempts > 2 || delay !== undefined ? 'failed' : 'connecting');
    scheduleRetry(delay ?? Math.min(RETRY_MAX_MS, RETRY_BASE_MS * 2 ** (attempts - 1)) * (0.75 + Math.random() * 0.5));
  };

  const onFrame = (ws: WebSocket, text: string, self: { user: string; peer: RoomPeer }): void => {
    let f: Record<string, unknown>;
    try {
      const parsed: unknown = JSON.parse(text);
      if (parsed === null || typeof parsed !== 'object') return;
      f = parsed as Record<string, unknown>;
    } catch {
      return;
    }
    switch (f.t) {
      case 'welcome': {
        if (welcomed) return;
        if (typeof f.user !== 'string' || !sameUser(f.user, self.user)) {
          // The token belongs to somebody else than the client thinks is
          // signed in: not a room to speak in under this name.
          log?.warn({ Category: 'sp00ky-client::channel' }, 'the room relay answered for another user; not joining');
          socket = null;
          ws.close();
          dropped(RETRY_REFUSED_MS);
          return;
        }
        welcomed = true;
        attempts = 0;
        awaitingPong = false;
        beat = setInterval(() => {
          // Two beats without an answer in between: the socket is dead, however
          // far apart a hidden tab's timers were allowed to fire.
          if (awaitingPong) return ws.close();
          awaitingPong = true;
          try {
            ws.send('{"t":"ping"}');
          } catch {
            // closing: `onclose` does the rest
          }
        }, BEAT_MS);
        hooks.onStatus('connected');
        for (const p of Array.isArray(f.peers) ? f.peers : []) {
          if (typeof p !== 'string' || p === self.peer || peers.has(p)) continue;
          peers.add(p);
          hooks.onPeer(p, true);
        }
        syncDirect();
        return;
      }
      case 'join': {
        if (!welcomed || typeof f.peer !== 'string' || f.peer === self.peer || peers.has(f.peer)) return;
        peers.add(f.peer);
        hooks.onPeer(f.peer, true);
        syncDirect();
        return;
      }
      case 'leave': {
        if (typeof f.peer !== 'string' || !peers.delete(f.peer)) return;
        inboxes.delete(f.peer);
        hooks.onPeer(f.peer, false);
        syncDirect();
        return;
      }
      case 'msg': {
        if (typeof f.from !== 'string' || !peers.has(f.from) || f.d === null || typeof f.d !== 'object') return;
        const d = f.d as { s?: unknown; m?: unknown };
        if (d.s !== undefined) {
          const s = d.s as { kind?: unknown; payload?: unknown; toPeer?: unknown } | null;
          if (!s || typeof s.kind !== 'string' || !SIGNAL_KINDS.has(s.kind)) return;
          onSignal?.({
            from: self.user,
            fromPeer: f.from,
            toPeer: typeof s.toPeer === 'string' ? s.toPeer : null,
            kind: s.kind as SignalKind,
            payload: typeof s.payload === 'string' ? s.payload : null,
          });
          return;
        }
        if ('m' in d) heard(f.from, d.m);
        return;
      }
      case 'pong':
        awaitingPong = false;
        return;
      case 'error': {
        const code = typeof f.code === 'string' ? f.code : 'unknown';
        log?.debug({ code, Category: 'sp00ky-client::channel' }, 'room relay refused');
        socket = null;
        ws.close();
        // `reauth` is the relay ending a long session: come back with the
        // token of now. Everything else is not fixed by asking again at once.
        if (code === 'reauth') {
          attempts = 0;
          dropped();
        } else dropped(RETRY_REFUSED_MS);
        return;
      }
    }
  };

  function connect(): void {
    if (closed || socket || !WS) return;
    const self = hooks.self();
    if (!self) return;
    const token = opts.token();
    if (!token) {
      // Signed in, and the session has no token yet (it is being restored).
      scheduleRetry(RETRY_BASE_MS);
      return;
    }
    let ws: WebSocket;
    try {
      ws = new WS(opts.url);
    } catch (error) {
      log?.warn({ error, Category: 'sp00ky-client::channel' }, 'the room relay address cannot be opened');
      hooks.onStatus('failed');
      return;
    }
    socket = ws;
    ws.onopen = () => {
      if (socket === ws) ws.send(JSON.stringify({ t: 'hello', v: PROTOCOL, token, peer: self.peer }));
    };
    ws.onmessage = (event: MessageEvent) => {
      if (socket === ws && typeof event.data === 'string') onFrame(ws, event.data, self);
    };
    ws.onclose = () => {
      if (socket === ws) dropped();
    };
    ws.onerror = () => {
      // `onclose` follows and does the work.
    };
  }

  hooks.onStatus('connecting');
  connect();

  return {
    send(to, data, key) {
      if (closed || !welcomed) return;
      const text = JSON.stringify(data);
      const wide = utf8Bytes(text, WHOLE_MAX_BYTES) > WHOLE_MAX_BYTES;
      if (!wide && !pumping && mayPass()) return deliver(to, data);
      const named = to ?? [...peers];
      const slot = wide && key !== undefined ? `${named.join(',')} ${key}` : null;
      const old = slot === null ? -1 : waiting.findIndex((w) => w.key === slot);
      if (old >= 0) waiting.splice(old, 1);
      waiting.push({ to: named, data, wide: wide ? text : null, key: slot });
      void pump();
    },
    close() {
      if (closed) return;
      closed = true;
      if (retry) clearTimeout(retry);
      retry = null;
      stopBeat();
      dropWaiting();
      direct?.close();
      const ws = socket;
      socket = null;
      welcomed = false;
      peers.clear();
      inboxes.clear();
      directOpen.clear();
      try {
        ws?.close();
      } catch {
        // already gone
      }
    },
  };
}

/**
 * One transport out of two: the user's own devices are reached through
 * `own` (the room), everybody else through `others` (the mesh between
 * users). Without `own`, the user's own devices are simply never reached.
 */
export function splitTransport(own: ChannelTransportFactory | null, others: ChannelTransportFactory): ChannelTransportFactory {
  return (hooks: TransportHooks): ChannelTransport => {
    const mesh = others(hooks);
    const room = own ? own(hooks) : null;
    return {
      supported: mesh.supported || (room?.supported ?? false),
      want(users) {
        const self = hooks.self()?.user ?? null;
        const rest = new Set(users);
        const mine = self !== null && rest.delete(self);
        room?.want(new Set(mine && self !== null ? [self] : []));
        mesh.want(rest);
      },
      send(to, message) {
        (room && to.user === hooks.self()?.user ? room : mesh).send(to, message);
      },
      close() {
        room?.close();
        mesh.close();
      },
    };
  };
}
