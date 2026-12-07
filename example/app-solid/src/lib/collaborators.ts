import type { SyncedDb } from '@spooky-sync/client-solid';
import type { schema } from '../schema.gen';
import { idString, toRecordId } from './ids';

export interface Collaborator {
  /** The `collaborates_on` edge, what removing them deletes. */
  edge: string;
  id: string;
  username?: string;
  profile_picture?: string | null;
}

/** Per-thread cache of collaborators so opening/switching threads paints avatars on frame 0. */
export const collaboratorsCache = new Map<string, Collaborator[]>();

const prefetchedThreads = new Set<string>();
const warmedPictures = new Set<string>();

/** Warm a user's avatar into the in-memory hot blob URL window so `peekUrl` hits synchronously. */
function warmProfilePictures(db: SyncedDb<typeof schema>, list: Collaborator[]) {
  const bucket = db.bucket('profile_pictures');
  for (const c of list) {
    const path = c.profile_picture;
    if (!path || warmedPictures.has(path)) continue;
    warmedPictures.add(path);
    void bucket
      .url(path)
      .then((lease) => lease?.release())
      .catch(() => {
        warmedPictures.delete(path);
      });
  }
}

/**
 * Batch-prefetch collaborators (and their avatars) for a set of threads in a
 * single query so clicking into a thread renders invited users immediately.
 */
export async function prefetchCollaborators(
  db: SyncedDb<typeof schema>,
  threadIds: ReadonlyArray<string>
): Promise<void> {
  const missing = threadIds.map(idString).filter((id) => id && !prefetchedThreads.has(id));
  if (missing.length === 0) return;
  for (const id of missing) prefetchedThreads.add(id);

  try {
    const [rows] = await db.remoteQuery<
      [Array<{ id: unknown; out: unknown; user: Collaborator | null }>]
    >('SELECT id, out, in.* AS user FROM collaborates_on WHERE out IN $threads', {
      threads: missing.map(toRecordId),
    });

    const grouped = new Map<string, Collaborator[]>();
    for (const id of missing) grouped.set(id, []);
    for (const r of rows ?? []) {
      if (!r.user) continue;
      const tid = idString(r.out);
      const list = grouped.get(tid);
      if (list) {
        list.push({ ...r.user, edge: idString(r.id), id: idString(r.user.id) });
      }
    }
    for (const [tid, list] of grouped) {
      collaboratorsCache.set(tid, list);
      warmProfilePictures(db, list);
    }
  } catch {
    for (const id of missing) prefetchedThreads.delete(id);
  }
}

/** Fetch fresh collaborators for one thread, updating the shared cache and warming avatars. */
export async function loadThreadCollaborators(
  db: SyncedDb<typeof schema>,
  threadId: string
): Promise<Collaborator[]> {
  const tid = idString(threadId);
  const [rows] = await db.remoteQuery<[Array<{ id: unknown; user: Collaborator | null }>]>(
    'SELECT id, in.* AS user FROM collaborates_on WHERE out = $thread',
    { thread: toRecordId(tid) }
  );
  const next = (rows ?? []).flatMap((r) =>
    r.user ? [{ ...r.user, edge: idString(r.id), id: idString(r.user.id) }] : []
  );
  collaboratorsCache.set(tid, next);
  prefetchedThreads.add(tid);
  warmProfilePictures(db, next);
  return next;
}
