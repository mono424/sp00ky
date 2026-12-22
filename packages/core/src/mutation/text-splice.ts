/**
 * A changed long text as the piece that changed.
 *
 * A row can hold a text of hundreds of kilobytes (a scene, a document kept as
 * JSON). Sending all of it for every small edit makes the write as slow as
 * the upload, seconds across an ocean or on a phone, and the outbox is one
 * lane: every later write of the client waits behind it. So an UPDATE whose
 * text differs from the previous one in one stretch is sent as that stretch,
 * and the server puts it into the text it holds (`remoteBatch`). It checks
 * first that its text is the one the edit was made on, by length and hash;
 * where it is not (somebody else wrote in between, an event of the app's
 * schema rewrote the field), the statement throws `SPLICE_BASE` before it
 * writes and the row is pushed again with the whole text. So it is after any
 * other refusal of a splice: what the server said of the splice need not hold
 * for the write.
 */

/** Texts shorter than this are always sent whole. */
export const SPLICE_MIN_CHARS = 8 * 1024;

/**
 * Texts longer than this, in bytes of UTF-8, are always sent whole. SurrealDB
 * builds no text over 1 MiB in a function (`GENERATION_ALLOCATION_LIMIT`), so
 * it could not put a longer one together. A little below, for the margin.
 */
export const SPLICE_MAX_BYTES = 1_000_000;

/** What the server throws when the text a splice was made on is not the one it holds. */
export const SPLICE_BASE = 'sp00ky: the text on the server is not the one this edit was made on';

/**
 * `after` as `before` with one stretch replaced. Positions and lengths count
 * characters (code points), as SurrealDB's string functions do.
 */
export interface TextSplice {
  /** Characters kept from the front. */
  readonly head: number;
  /** Where the kept rest starts in `before`. */
  readonly tail: number;
  /** What goes between the two. */
  readonly text: string;
  /** Length and hash of `before`. */
  readonly length: number;
  readonly hash: number;
}

const isHigh = (c: number): boolean => c >= 0xd800 && c <= 0xdbff;
const isLow = (c: number): boolean => c >= 0xdc00 && c <= 0xdfff;

/** Characters (code points) of `s` between two UTF-16 positions, neither inside a pair. */
function countChars(s: string, from: number, to: number): number {
  let n = to - from;
  for (let i = from + 1; i < to; i++) {
    if (isLow(s.charCodeAt(i)) && isHigh(s.charCodeAt(i - 1))) n--;
  }
  return n;
}

/**
 * The Jenkins one-at-a-time hash of the text's UTF-8 bytes, as SurrealDB's
 * `crypto::joaat`. Not a secret and not meant to resist anybody: it tells two
 * versions of one text apart, next to their length. It is the one hash both
 * sides have that needs no asynchronous call here.
 */
export function joaat(text: string): number {
  const bytes = new TextEncoder().encode(text);
  let h = 0;
  for (let i = 0; i < bytes.length; i++) {
    h = (h + bytes[i]) | 0;
    h = (h + (h << 10)) | 0;
    h ^= h >>> 6;
  }
  h = (h + (h << 3)) | 0;
  h ^= h >>> 11;
  h = (h + (h << 15)) | 0;
  return h >>> 0;
}

/** Whether `text` is too long for the server to put together. */
const isTooLong = (text: string): boolean =>
  text.length > SPLICE_MAX_BYTES || (text.length * 3 > SPLICE_MAX_BYTES && new TextEncoder().encode(text).length > SPLICE_MAX_BYTES);

/**
 * The splice from `before` to `after`, or `null` when sending `after` whole
 * is the better deal: a short text, no change, or one that replaces more than
 * half of it. And when there is no other way: a text the server cannot build.
 */
export function spliceOf(before: unknown, after: unknown): TextSplice | null {
  if (typeof before !== 'string' || typeof after !== 'string') return null;
  if (after.length < SPLICE_MIN_CHARS || before === after) return null;
  const most = Math.min(before.length, after.length);
  let start = 0;
  while (start < most && before.charCodeAt(start) === after.charCodeAt(start)) start++;
  let end = 0;
  while (end < most - start && before.charCodeAt(before.length - 1 - end) === after.charCodeAt(after.length - 1 - end)) end++;
  // Never cut a surrogate pair in two: its halves are no characters.
  if (start > 0 && isHigh(before.charCodeAt(start - 1))) start--;
  if (end > 0 && isLow(before.charCodeAt(before.length - end))) end--;
  const text = after.slice(start, after.length - end);
  if (text.length > after.length / 2 || isTooLong(after)) return null;
  const head = countChars(before, 0, start);
  const tail = head + countChars(before, start, before.length - end);
  const length = tail + countChars(before, before.length - end, before.length);
  return { head, tail, text, length, hash: joaat(before) };
}
