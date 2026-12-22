/**
 * The `session::id()`s of the sockets a client has had, oldest first.
 *
 * An edge of a view names the socket that registered the view, which need not
 * be the one now open, so the LIVE query is filtered to all of them (see
 * `listRefLive`). An id that is missing here would cost the changes of every
 * row whose edge names it: such a list says so (`UNKNOWN_SOCKET`), and the
 * LIVE of a user's own table then goes without the filter.
 */

/** Stands in the list for sockets whose id it does not have. No session has this id. */
export const UNKNOWN_SOCKET = 'unknown';

/** More reconnects than that within the life of a view are left to the unfiltered LIVE. */
export const MAX_SESSION_IDS = 128;

export class SessionIds {
  private seen: readonly string[] = [];
  /** Whether the socket now open has said its id. */
  private known = true;

  /** A socket opened. */
  opened(): void {
    if (!this.known) this.keep([UNKNOWN_SOCKET, ...this.seen]);
    this.known = false;
  }

  /** The socket now open said its id. */
  learned(sid: string): void {
    this.known = true;
    this.keep([...this.seen, sid]);
  }

  /** Ids from before all of these. */
  adopt(earlier: ReadonlyArray<string>): void {
    this.keep([...earlier.filter((sid) => typeof sid === 'string' && sid !== ''), ...this.seen]);
  }

  /** For a LIVE of this client: the open socket needs no id, the server knows who asks. */
  list(): readonly string[] {
    return this.seen;
  }

  /** For whoever comes after this client: the open socket is an earlier one to them. */
  all(): readonly string[] {
    return this.known || this.seen.includes(UNKNOWN_SOCKET) ? this.seen : [UNKNOWN_SOCKET, ...this.seen];
  }

  private keep(ids: ReadonlyArray<string>): void {
    const real = [...new Set(ids)].filter((sid) => sid !== UNKNOWN_SOCKET);
    const lost = ids.includes(UNKNOWN_SOCKET) || real.length > MAX_SESSION_IDS;
    this.seen = [...(lost ? [UNKNOWN_SOCKET] : []), ...real.slice(-MAX_SESSION_IDS)];
  }
}
