import { describe, expect, it } from 'vitest';
import { MAX_SESSION_IDS, SessionIds, UNKNOWN_SOCKET } from './session-ids';

describe('SessionIds', () => {
  it('names every socket once, those of the page before first', () => {
    const ids = new SessionIds();
    ids.opened();
    expect(ids.list()).toEqual([]);
    ids.learned('b');
    ids.learned('b');
    ids.adopt(['a', '', 'b', 7 as unknown as string]);
    ids.opened();
    ids.learned('c');
    expect(ids.list()).toEqual(['a', 'b', 'c']);
    expect(ids.all()).toEqual(['a', 'b', 'c']);
  });

  it('says so when a socket closed without a word, or there were too many', () => {
    const ids = new SessionIds();
    ids.opened();
    // The one open is no gap for its own LIVE, but for the page after it.
    expect(ids.list()).toEqual([]);
    expect(ids.all()).toEqual([UNKNOWN_SOCKET]);
    ids.opened();
    ids.learned('b');
    expect(ids.list()).toEqual([UNKNOWN_SOCKET, 'b']);
    const next = new SessionIds();
    next.adopt(ids.all());
    next.opened();
    next.learned('c');
    expect(next.list()).toEqual([UNKNOWN_SOCKET, 'b', 'c']);

    const many = new SessionIds();
    for (let i = 0; i <= MAX_SESSION_IDS; i++) {
      many.opened();
      many.learned(`s${i}`);
      if (i < MAX_SESSION_IDS) expect(many.list()).not.toContain(UNKNOWN_SOCKET);
    }
    expect(many.list()).toHaveLength(MAX_SESSION_IDS + 1);
    expect(many.list()[0]).toBe(UNKNOWN_SOCKET);
    expect(many.list()[1]).toBe('s1');
  });
});
