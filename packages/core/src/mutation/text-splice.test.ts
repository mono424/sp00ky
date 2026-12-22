import { describe, expect, it } from 'vitest';
import { joaat, spliceOf, SPLICE_MAX_BYTES, SPLICE_MIN_CHARS } from './text-splice';

const long = 'a "scene" é😀 '.repeat(1200);

/** What the server does with a splice, in characters. */
const apply = (before: string, s: NonNullable<ReturnType<typeof spliceOf>>): string => {
  const chars = [...before];
  expect(s.length).toBe(chars.length);
  expect(s.hash).toBe(joaat(before));
  return chars.slice(0, s.head).join('') + s.text + chars.slice(s.tail).join('');
};

describe('spliceOf', () => {
  it('is the one stretch that changed, wherever it is', () => {
    const at = long.length >> 1;
    for (const after of [
      `new ${long}`,
      `${long} new`,
      `${long.slice(0, at)}new${long.slice(at + 5)}`,
      long.slice(0, at) + long.slice(at + 700),
      long.replace('scene', 'Scene'),
      // The emoji's halves: one kept, one changed.
      `${long.slice(0, long.indexOf('😀'))}😁${long.slice(long.indexOf('😀') + 2)}`,
      `${long.slice(0, long.indexOf('😀'))}\u{1FA00}${long.slice(long.indexOf('😀') + 2)}`,
      `${long}😀`,
      // The changed text repeats what is around it.
      long + long.slice(0, 26),
    ]) {
      const s = spliceOf(long, after)!;
      expect(s).not.toBeNull();
      expect(apply(long, s)).toBe(after);
      expect(s.text.length).toBeLessThan(after.length / 2);
    }
  });

  it('agrees with a random edit at a random place', () => {
    let x = 42;
    const rnd = (n: number) => (x = (x * 1103515245 + 12345) & 0x7fffffff) % n;
    const chars = [...long];
    for (let i = 0; i < 300; i++) {
      const at = rnd(chars.length);
      const del = rnd(40);
      const ins = ['', 'x', '😀', 'é"', '😀😁'][rnd(5)].repeat(rnd(6));
      const after = [...chars.slice(0, at), ins, ...chars.slice(at + del)].join('');
      const s = spliceOf(long, after);
      if (after === long) expect(s).toBeNull();
      else expect(apply(long, s!)).toBe(after);
    }
  });

  it('sends whole what is short, unchanged, mostly new, or was no text before', () => {
    expect(spliceOf(long, long)).toBeNull();
    // SurrealDB builds no text over 1 MiB: bytes count, not characters.
    const ascii = 'a'.repeat(SPLICE_MAX_BYTES - 1);
    expect(spliceOf(ascii, `${ascii}b`)).not.toBeNull();
    expect(spliceOf(ascii, `${ascii}bc`)).toBeNull();
    const umlauts = 'ä'.repeat(SPLICE_MAX_BYTES / 2);
    expect(spliceOf(umlauts, `${umlauts}b`)).toBeNull();
    expect(spliceOf(`${umlauts}b`, umlauts)).not.toBeNull();
    expect(spliceOf(null, long)).toBeNull();
    expect(spliceOf(undefined, long)).toBeNull();
    expect(spliceOf({ a: 1 }, { a: 2 })).toBeNull();
    expect(spliceOf(long, null)).toBeNull();
    expect(spliceOf(long, 'z'.repeat(SPLICE_MIN_CHARS * 2))).toBeNull();
    expect(spliceOf('ab', 'abc')).toBeNull();
    expect(spliceOf('', long)).toBeNull();
  });
});

describe('joaat', () => {
  it("is SurrealDB's crypto::joaat", () => {
    // Read from SurrealDB 4.0.1.
    expect(joaat('abc')).toBe(3977453403);
    expect(joaat('héé♟️😀')).toBe(139690926);
  });
});
