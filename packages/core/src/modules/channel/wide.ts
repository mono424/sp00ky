/**
 * Messages too big for one frame of the room relay.
 *
 * The relay takes frames of 64 KB and closes a socket that sends a bigger
 * one, without a word. A write can be bigger than that (a scene, a document
 * kept as JSON), and it is exactly the write the normal sync is slowest with.
 * So such a message is compressed and, where that is not enough, sent in
 * parts:
 *
 *   {"z":"<id>","i":<part>,"n":<parts>,"d":"<base64 of a piece of the gzip>"}
 *
 * in place of the message itself. The parts of one message come in order (one
 * socket, one relay), and a receiver that misses one drops the rest: the
 * normal sync brings the write. A client that does not know this frame
 * ignores it, for the same reason.
 *
 * The Dart client speaks the same (`wide.dart`).
 */

/** A message up to this many bytes goes as it is. Under the relay's 65536, with room for the envelope. */
export const WHOLE_MAX_BYTES = 48 * 1024;
/** Base64 characters per part. */
export const PART_CHARS = 48 * 1024;
/** Parts per message, so about 570 KB compressed: a few MB of JSON. More than that waits for the normal sync. */
export const MAX_PARTS = 16;
/**
 * How long the next big message waits per part of the one before it, so about
 * 25 frames a second. The relay drops frames past 200 a second, which costs a
 * message one of its parts, and a drag that writes a scene on every step would
 * fill an uplink. Updates that wait are replaced by the next one of the same
 * fields (`supersedeKey`).
 */
export const PART_PACE_MS = 40;
/** What a compressed message may unpack to. */
export const MAX_UNPACKED_BYTES = 16 * 1024 * 1024;
/** Unfinished messages kept per sender. */
const MAX_OPEN = 4;

export interface WidePart {
  readonly z: string;
  readonly i: number;
  readonly n: number;
  readonly d: string;
}

/**
 * What an update writes, as one name, or undefined for any other message. Of
 * two updates with one name waiting to be sent, only the later is worth it.
 */
export function supersedeKey(message: unknown): string | undefined {
  if (message === null || typeof message !== 'object') return undefined;
  const m = message as { t?: unknown; kind?: unknown; table?: unknown; id?: unknown; patch?: unknown };
  if (m.t !== 'op' || (m.kind !== undefined && m.kind !== 'update') || m.patch === null || typeof m.patch !== 'object') return undefined;
  return JSON.stringify([m.table, m.id, ...Object.keys(m.patch).sort()]);
}

/** Bytes `text` has as UTF-8, or more than `limit` as soon as that is certain. */
export function utf8Bytes(text: string, limit = Infinity): number {
  if (text.length > limit) return text.length;
  let n = 0;
  for (let i = 0; i < text.length && n <= limit; i++) {
    const c = text.charCodeAt(i);
    // A surrogate is half of a character of four bytes.
    n += c < 0x80 ? 1 : c < 0x800 || (c >= 0xd800 && c <= 0xdfff) ? 2 : 3;
  }
  return n;
}

const toBase64 = (bytes: Uint8Array): string => {
  let s = '';
  // In slices: an argument list has a limit.
  for (let i = 0; i < bytes.length; i += 0x8000) s += String.fromCharCode(...bytes.subarray(i, i + 0x8000));
  return btoa(s);
};

const fromBase64 = (b64: string): Uint8Array<ArrayBuffer> => {
  const s = atob(b64);
  const out = new Uint8Array(s.length);
  for (let i = 0; i < s.length; i++) out[i] = s.charCodeAt(i);
  return out;
};

/** Read a stream to its end, or null once it is longer than `limit`. */
async function readAll(stream: ReadableStream<Uint8Array>, limit: number): Promise<Uint8Array<ArrayBuffer> | null> {
  const reader = stream.getReader();
  const chunks: Uint8Array[] = [];
  let size = 0;
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    size += value.byteLength;
    if (size > limit) {
      void reader.cancel().catch(() => {});
      return null;
    }
    chunks.push(value);
  }
  const out = new Uint8Array(size);
  let at = 0;
  for (const c of chunks) {
    out.set(c, at);
    at += c.byteLength;
  }
  return out;
}

const pipe = (bytes: Uint8Array<ArrayBuffer>, through: CompressionStream | DecompressionStream): ReadableStream<Uint8Array> =>
  new Blob([bytes]).stream().pipeThrough(through as unknown as ReadableWritablePair<Uint8Array, Uint8Array>);

/** Whether this runtime can pack and unpack (every browser since 2023, Node 18). */
export const wideSupported = (): boolean =>
  typeof CompressionStream !== 'undefined' && typeof DecompressionStream !== 'undefined' && typeof Blob !== 'undefined';

/** The parts of a message, or null when it is too big for this path. */
export async function packWide(text: string, id: string): Promise<WidePart[] | null> {
  const zipped = await readAll(pipe(new TextEncoder().encode(text), new CompressionStream('gzip')), (MAX_PARTS * PART_CHARS * 3) / 4);
  if (!zipped) return null;
  const b64 = toBase64(zipped);
  const n = Math.ceil(b64.length / PART_CHARS);
  if (n > MAX_PARTS) return null;
  return Array.from({ length: n }, (_, i) => ({ z: id, i, n, d: b64.slice(i * PART_CHARS, (i + 1) * PART_CHARS) }));
}

/** A frame that claims to be a part, checked, or null. */
export function widePart(raw: unknown): WidePart | null {
  if (raw === null || typeof raw !== 'object') return null;
  const p = raw as Partial<Record<keyof WidePart, unknown>>;
  if (typeof p.z !== 'string' || p.z.length === 0 || p.z.length > 64) return null;
  if (!Number.isInteger(p.i) || !Number.isInteger(p.n) || typeof p.d !== 'string' || p.d.length > PART_CHARS) return null;
  const [i, n] = [p.i as number, p.n as number];
  return n >= 1 && n <= MAX_PARTS && i >= 0 && i < n ? { z: p.z, i, n, d: p.d } : null;
}

/** Puts the parts of the messages of one sender back together. */
export class WideInbox {
  private readonly open = new Map<string, string[]>();

  /** The whole base64 once `part` was the last one missing, else null. */
  add(part: WidePart): string | null {
    const have = this.open.get(part.z) ?? [];
    // In order or not at all: a gap means a part was lost on the way.
    if (part.i !== have.length) {
      this.open.delete(part.z);
      return null;
    }
    have.push(part.d);
    if (have.length === part.n) {
      this.open.delete(part.z);
      return have.join('');
    }
    this.open.set(part.z, have);
    if (this.open.size > MAX_OPEN) this.open.delete(this.open.keys().next().value as string);
    return null;
  }
}

/** The message a complete base64 holds, or undefined when it is not one. */
export async function unpackWide(b64: string): Promise<unknown> {
  try {
    const bytes = await readAll(pipe(fromBase64(b64), new DecompressionStream('gzip')), MAX_UNPACKED_BYTES);
    return bytes ? JSON.parse(new TextDecoder().decode(bytes)) : undefined;
  } catch {
    return undefined;
  }
}
