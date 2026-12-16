-- ==================================================
-- SPOOKY SESSION GUARD
-- Whether the CALLING session may still sync, decided by the app.
--
-- SurrealDB checks a record-access token when a session authenticates and
-- never again: a WebSocket that authenticated before a password reset keeps
-- its `$auth` for as long as it stays open, whatever the access method's
-- AUTHENTICATE clause would now say about its token. The guard is how an app
-- ends such a session for sync. Every rule below that admits a signed-in
-- session by `$auth.id` also asks `fn::sp00ky::session_live()`, and so do the
-- per-user `_00_list_ref_user_<id>` tables the SSP defines
-- (ssp-node/src/tables.rs). SurrealDB evaluates a table rule again for every
-- LIVE notification, with the subscriber's `$auth` and `$token`, so a session
-- the guard turns down receives nothing from the next change on, without
-- having to reconnect.
--
-- The body is `sessionGuard` from sp00ky.yml: a SurrealQL expression over
-- `$auth` (the row, re-read on every evaluation) and `$token` (the claims the
-- session authenticated with), for example
--     sessionGuard: "$auth.session_epoch = NONE OR ($token.iat ?? 0) >= $auth.session_epoch"
-- `spky migrate` puts it in place of the marked `RETURN true` below
-- (`schema_builder::apply_session_guard`); without one every session is live,
-- as before the guard existed. Anything but `true` refuses.
--
-- It runs where a PERMISSIONS clause runs, with permissions off, so it can read
-- a field the caller cannot (a hidden `session_epoch`). Called from a statement
-- the caller runs itself it would see such a field as NONE and let a stale
-- session through, which is why `fn::query::register` asks the probe below
-- instead of calling it. An app may call it from its own table rules too: the
-- SSP reads it as `true` when it folds a table's SELECT rule into a view
-- (ssp/src/permission_inject.rs), because the view reaches clients through
-- the guarded edge tables.
-- ==================================================
DEFINE FUNCTION OVERWRITE fn::sp00ky::session_live() -> bool {
    RETURN true; -- sp00ky:sessionGuard
} PERMISSIONS FULL;

-- The guard, asked from a caller's own statement. `live` is readable only where
-- the guard holds, and a field rule is evaluated with permissions off, so
-- `SELECT live FROM ONLY _00_session_guard:probe` answers `{ live: true }` to a
-- live session and `{ live: NONE }` to one the guard refuses. A missing row
-- answers NONE, which `fn::query::register` lets through: a database the probe
-- never reached behaves as it did before the guard instead of refusing every
-- registration. Re-written by the internal schema on every migrate.
DEFINE TABLE OVERWRITE _00_session_guard SCHEMALESS
    PERMISSIONS FOR select FULL, FOR create, update, delete NONE;
DEFINE FIELD OVERWRITE live ON TABLE _00_session_guard TYPE bool
    PERMISSIONS FOR select WHERE fn::sp00ky::session_live(), FOR create, update NONE;
UPSERT _00_session_guard:probe SET live = true;

-- ==================================================
-- SPOOKY INCANTATION
-- The Registry of active Live Queries (Incantations).
--
-- Scoped per USER, not per session — one row is SHARED by every tab, window
-- and device of that user. This mirrors `_00_list_ref` below, which was moved
-- off session scoping for the same reason; `_00_query` was the straggler.
--
-- Session scoping (`clientId = session::id()`) actively broke a user with two
-- tabs open. The second tab's registration overwrites `clientId`, after which
-- the first tab can no longer read its own row: its `rowCount` probe returns
-- NONE, so it cannot tell "no results" from "edges still flushing" and latches
-- an empty list; and its `fn::query::heartbeat` UPDATE matches zero rows and
-- returns success, so the TTL refresh becomes a SILENT no-op. When the winning
-- tab closes, nothing refreshes `lastActiveAt`, the sweep deletes the row AND
-- every edge, and the surviving tab goes blank.
--
-- Anonymous rows belong to the sessions in their `subscribers`. A signed-out
-- registration is stored as `auth_id = 'anon'` when the deployment has
-- `anonymousLiveQueries` on, and as `auth_id = ''` (no identity) when it has
-- it off; both spellings are anonymous here. Every logged-out visitor shares
-- the one `anon` identity, so the user branch cannot tell them apart, and
-- gating on `auth_id = 'anon'` alone let any guest list every visitor's views,
-- rewrite them, and DELETE them (the delete event then tears the SSP view down
-- under its owner). The SSP appends the registering `session::id()` to
-- `subscribers` on every registration, so the session that registered a view
-- can read it back and heartbeat it. A reconnect gets a new session id that
-- is not in the set: its heartbeat matches no row, the client takes that as a
-- reclaimed view and re-registers, and the registration adds the new session.
--
-- Admitting only `'anon'` locked every signed-out page of a deployment without
-- `anonymousLiveQueries` out of its own row: its `rowCount` read-back came
-- back NONE, so the client could never tell an empty view from one still
-- flushing and its preload never settled ("Connecting..." forever).
--
-- The check reads `session::id()`, which the caller cannot choose. It does not
-- trust any id the caller passes: anonymous session ids, like anonymous query
-- ids, are readable by anyone on `_00_list_ref_anon`. For the same reason the
-- SSP does not add a session to an anonymous row on the strength of its id:
-- the registration must also carry the hash of the owning page's secret (see
-- `ownerHash` below), or a guest who read an id off `_00_list_ref_anon` could
-- join that row through `fn::query::register` and then delete it. An `''`
-- row needs no such proof: its edges go to `_00_list_ref` stamped
-- `auth_id = ''`, which that table's rule shows to no caller, so its id (a
-- hash salted per page) never leaves the page that registered it. An `''` row
-- can also be a signed-in user's view registered before its session had an
-- identity; that session reads it back the same way until its re-registration
-- rebuilds the view under the user (`discard_view_without_identity` in
-- ssp-node/src/node.rs).
--
-- The rule is checked against the row after an UPDATE as well as before it,
-- so an UPDATE that would leave the caller's own session out of `subscribers`
-- is refused: an anonymous session cannot drop its own entry while others
-- remain (`fn::query::unsubscribe` / `fn::query::leave` then change nothing
-- and the TTL sweep reclaims the row, as it always could).
--
-- `$auth.id != NONE` guards the cast so the rule evaluates cleanly for an
-- anonymous caller instead of erroring.
--
-- The user branch also asks the session guard (top of this file): a socket the
-- app has ended can no longer read its user's rows or heartbeat them, so its
-- heartbeat comes back empty and the client re-registers, which
-- `fn::query::register` refuses with an authentication error.
--
-- `delete` is granted deliberately: the row DELETE is the only trigger wired
-- to `/view/unregister` (see the _00_dbsp_cleanup event below), so without it
-- the sole working teardown is the TTL sweep. The refcount that decides
-- whether a delete is safe lives in `fn::query::unsubscribe`, not here.
--
-- `create` is not granted to anyone. Rows are written only by the SSP (on
-- `/view/register`, reached through `fn::query::register`), and the SSP
-- re-registers every row it finds here when it boots, so a planted row would
-- become a live view built from whatever `surql` and `params` it carried. The
-- per-field `FOR update NONE` below closes the same door on rows a caller
-- does own: `params.auth.id` is the identity the SSP injects into permission
-- predicates at boot, `surql` skips the allowlist there, and `ttl` decides
-- when the sweep may reclaim the view. Callers keep `subscribers` and a
-- `lastActiveAt` no later than now, which is all heartbeat, unsubscribe and
-- leave write.
--
-- The SSP runs as root and bypasses all of this.
-- ==================================================

DEFINE TABLE OVERWRITE _00_query SCHEMALESS
    PERMISSIONS
      FOR select, update, delete
        WHERE ($auth.id != NONE AND auth_id = <string>$auth.id AND fn::sp00ky::session_live())
           OR (auth_id IN ['anon', ''] AND subscribers[*].id CONTAINS <string>session::id())
      FOR create NONE;

-- The raw query string (for re-hydration/debugging)
DEFINE FIELD OVERWRITE surql ON TABLE _00_query TYPE option<string> PERMISSIONS FOR update NONE;

-- The registration's parameters, with the caller's identity the SSP injects
-- into permission predicates (`auth.id`, `access`). Written by the SSP only;
-- see the table rule above.
DEFINE FIELD OVERWRITE params ON TABLE _00_query PERMISSIONS FOR update NONE;

-- The session that registered most recently. No longer a permission key (see
-- the table rule above) — kept because every `_00_list_ref` edge copies it off
-- this row, and for observability.
DEFINE FIELD OVERWRITE clientId ON TABLE _00_query TYPE option<string> PERMISSIONS FOR update NONE;

-- Who is currently watching this shared incantation: one entry per WebSocket
-- session, `{ id: <session::id()>, seenAt: <datetime> }`.
--
-- ADVISORY, not authoritative. It gates only the EAGER release paths: in
-- `fn::query::unsubscribe` the last subscriber to leave deletes the row and
-- with it the view and every edge; in `fn::query::leave` (a page going away)
-- it pulls the row's expiry in to a short grace. `lastActiveAt` below remains the SOLE
-- authority for the TTL sweep, because a client that crashes never removes its
-- entry — gating expiry on an empty array would pin a view forever.
--
-- On an anonymous row it is also the access list: only a session named here
-- can read or write the row (see the table rule above).
--
-- Self-pruning: every writer drops entries older than this row's own `ttl` in
-- the same statement that appends its own, so the array is bounded by the
-- sessions active within one TTL window rather than by reconnect count.
--
-- Deliberately NOT `subscribers[*] ... FLEXIBLE`: SurrealDB rejects FLEXIBLE
-- on a SCHEMALESS table, and this one is SCHEMALESS. A bare array<object>
-- already accepts arbitrary keys here — pinned by
-- tests/surrealdb/shared_query_semantics.test.ts.
DEFINE FIELD OVERWRITE subscribers ON TABLE _00_query TYPE array<object> DEFAULT [];

-- `sha256` of the secret of the page that owns an anonymous row, forwarded by
-- `fn::query::register` from the client's `$config.owner`. The SSP stores it
-- with the first registration that brings one and refuses (409
-- `owner_mismatch`) any later registration of the row that brings another
-- (`OWNER_GUARD` in ssp-node/src/node.rs), so only the page that minted the
-- secret, on any of its sockets, can subscribe to the row. A row without one
-- predates the check and stays joinable. Never set on a signed-in user's row,
-- which every tab of that user shares.
--
-- Hidden and frozen for every caller: knowing the hash would not get anyone
-- past the SSP (it hashes what the caller sends), but nothing outside the SSP
-- has a use for it, and a caller who could rewrite it could take the row over.
DEFINE FIELD OVERWRITE ownerHash ON TABLE _00_query TYPE option<string>
    PERMISSIONS FOR select NONE, FOR update NONE;

-- The auth user id that registered this query. The SSP propagates it
-- onto each `_00_list_ref` row so live-query delivery can be gated on
-- the user (stable across re-auth / reconnect) instead of the per-
-- connection `session::id()`. Empty string means "no auth recorded",
-- which is fine for SSP-only registrations and unreadable to any
-- real authenticated user via the list_ref permission below.
DEFINE FIELD OVERWRITE auth_id ON TABLE _00_query TYPE string DEFAULT '' PERMISSIONS FOR update NONE;

-- For garbage collection (Heartbeat). A caller may move it to now (heartbeat)
-- or back (leave), never ahead, which would hold the view past its TTL.
DEFINE FIELD OVERWRITE lastActiveAt ON TABLE _00_query TYPE datetime DEFAULT time::now()
    PERMISSIONS FOR update WHERE $value <= time::now();

-- How long this Incantation stays alive without activity
DEFINE FIELD OVERWRITE ttl ON TABLE _00_query TYPE duration PERMISSIONS FOR update NONE;

-- Metrics: lifecycle and per-query observability. The SSP keeps a rolling
-- window of materialization samples per view and writes the persisted
-- percentiles on each ingest, so consumers can read them without
-- re-running the query.
DEFINE FIELD OVERWRITE createdAt ON TABLE _00_query TYPE datetime DEFAULT time::now() READONLY;
DEFINE FIELD OVERWRITE registrationTime ON TABLE _00_query TYPE option<float> PERMISSIONS FOR update NONE;
DEFINE FIELD OVERWRITE materializationP55 ON TABLE _00_query TYPE option<float> PERMISSIONS FOR update NONE;
DEFINE FIELD OVERWRITE materializationP90 ON TABLE _00_query TYPE option<float> PERMISSIONS FOR update NONE;
DEFINE FIELD OVERWRITE materializationP99 ON TABLE _00_query TYPE option<float> PERMISSIONS FOR update NONE;
DEFINE FIELD OVERWRITE lastIngestLatency ON TABLE _00_query TYPE option<float> PERMISSIONS FOR update NONE;
DEFINE FIELD OVERWRITE updateCount ON TABLE _00_query TYPE int DEFAULT 0 PERMISSIONS FOR update NONE;
DEFINE FIELD OVERWRITE rowCount ON TABLE _00_query TYPE int DEFAULT 0 PERMISSIONS FOR update NONE;
-- Publish state of the view behind this row, written by the SSP:
--   'materializing'  the SSP has (re)computed the set and its edges are in
--                    flight to `_00_list_ref*`;
--   'ready'          the edges are committed (flipped inside the same
--                    transaction that writes them), so "no edges" now really
--                    means "no rows".
-- NONE = written by a server that predates the marker; clients then fall
-- back to `rowCount` alone. No DEFAULT on purpose.
DEFINE FIELD OVERWRITE state ON TABLE _00_query TYPE option<string>
    ASSERT $value == NONE OR $value IN ['materializing', 'ready']
    PERMISSIONS FOR update NONE;
DEFINE FIELD OVERWRITE errorCount ON TABLE _00_query TYPE int DEFAULT 0 PERMISSIONS FOR update NONE;

-- ==================================================
-- SPOOKY LIST REF
-- The current list of results for a query/incantation.
-- Read-only to record-token callers — only the SSP (root) writes here, so
-- clients can never forge entries into their own view. Scoped by
-- `session::id()`: the SSP propagates the originating session's id from
-- _00_query.clientId onto each list-ref row, so a token-bearer only sees
-- its own list refs.
-- ==================================================

-- Scoped per user, not per session. The originating session's
-- `auth.id` is copied here from `_00_query.auth_id` at write time, so
-- every session of the same user receives LIVE updates for queries
-- that user has registered, regardless of which connection wrote
-- them. The client still filters in-memory by registered queryId
-- (see `Sp00kySync.handleRemoteListRefChange`), so cross-session
-- entries it doesn't care about are dropped after delivery. A session the
-- app's session guard has ended (top of this file) receives none.
DEFINE TABLE OVERWRITE _00_list_ref SCHEMALESS
    PERMISSIONS FOR select WHERE auth_id = <string>$auth.id AND fn::sp00ky::session_live();

DEFINE FIELD OVERWRITE in ON TABLE _00_list_ref TYPE record;

DEFINE FIELD OVERWRITE out ON TABLE _00_list_ref TYPE record;

DEFINE FIELD OVERWRITE clientId ON TABLE _00_list_ref TYPE string;

DEFINE FIELD OVERWRITE auth_id ON TABLE _00_list_ref TYPE string DEFAULT '';

DEFINE FIELD OVERWRITE version ON TABLE _00_list_ref TYPE int;

DEFINE FIELD OVERWRITE updatedAt ON TABLE _00_list_ref TYPE datetime VALUE time::now() READONLY;

DEFINE FIELD OVERWRITE parent ON TABLE _00_list_ref TYPE option<record<_00_list_ref>>;

DEFINE FIELD OVERWRITE parent_rel ON TABLE _00_list_ref TYPE option<string>;

-- ==================================================
-- SPOOKY STREAM PROCESSOR STATE
-- Stores the local state of the stream processor (DBSP)
-- ==================================================

-- Remote-only meta tables (not synced to client). Stays FULL because only the
-- root token (used by the SSP and the scheduler) ever reaches this table —
-- record-token callers can't address it.
DEFINE TABLE OVERWRITE _00_module_state SCHEMALESS PERMISSIONS FULL;

-- Unregister from DBSP on deletion
DEFINE EVENT OVERWRITE _00_dbsp_cleanup ON TABLE _00_query WHEN $event = "DELETE" THEN {
    let $result = mod::dbsp::unregister_view(<string>$before.id);
};

-- Note: Registration is now handled explicitly by fn::query::register calling mod::dbsp::register_view
-- The previous _00_dbsp_register event is removed to prevent recursion and double-registration.

-- ==================================================
-- SPOOKY VERSION
-- Tracks the version of every record for sync. Each row is keyed by the
-- record it versions (_00_version:[game:a]), so the generated events and the
-- SSP/scheduler scans read it by key: SurrealDB 4.0.1 scans the table for a
-- `WHERE record_id = $after.id` inside an event. Rows with random ids are
-- from before that; the scheduler moves them. See docs/version-ledger.md.
-- Permission inherits from the linked record: dereferencing record_id under
-- the caller's permission context returns NONE when the user can't read the
-- target row, which makes the version row invisible too.
-- ==================================================
DEFINE TABLE OVERWRITE _00_version SCHEMALESS
    PERMISSIONS FOR select WHERE record_id.id != NONE;
DEFINE FIELD OVERWRITE record_id ON TABLE _00_version TYPE record;
DEFINE FIELD OVERWRITE version ON TABLE _00_version TYPE int;
DEFINE INDEX OVERWRITE idx_record_id ON TABLE _00_version COLUMNS record_id UNIQUE;

-- ==================================================
-- SPOOKY CLIENT ACKS
-- The id of the last outbox mutation the server applied for each client,
-- keyed by the signed-in user and the client id the mutation id carries
-- (_00_client:[user:u1, 'k3x9a2bq']). Every pushed row writes it in its own
-- transaction, so after a push whose answer was lost the client can ask which
-- of the rows it sends again already committed, instead of applying them a
-- second time over what other clients wrote since. See
-- `spooky_core::mutation::rows::remote_batch`. A signed-in user reads and
-- writes only rows keyed by itself; anonymous clients do not use the table.
-- ==================================================
DEFINE TABLE OVERWRITE _00_client SCHEMALESS
    PERMISSIONS
      FOR select, create, update
        WHERE $auth.id != NONE AND record::id(id)[0] = $auth.id
      FOR delete NONE;

-- CRDT and cursor state live inline on the parent record itself —
-- `@crdt`-only fields hold a base64 LoroDoc snapshot directly; `@crdt
-- @cursor` fields hold an `option<object> FLEXIBLE` of shape `{ state,
-- cursors }` (the schema-builder rewrites the user's TYPE clause).
-- No sidecar tables. Sync-down naturally carries CRDT state with the
-- parent row; cross-browser delivery rides the parent's existing LIVE
-- feed without a follow-up subquery.

-- ==================================================
-- SPOOKY ADMIN (operator roster)
-- The `user` table belongs to the app, not to sp00ky, so we can't gate
-- on a `role` field that may not exist — and a self-writable role field
-- would be a privilege-escalation hole anyway. This table is the whole
-- admin concept: a row here means "may edit feature flags from the
-- DevTools panel".
--
-- Root-written ONLY, via `spky admin add|remove|list`. create/update/
-- delete are denied unconditionally, so a record token cannot insert its
-- own row even with a forged mutation. Nobody self-promotes.
--
-- SELECT is scoped to the caller's OWN row (same shape as
-- _00_user_feature below). That lets the panel answer "am I an admin?"
-- with one query while the roster itself stays unreadable: a non-admin
-- gets [], an admin gets exactly one row — their own.
--
-- The _00_feature_flag / _00_user_feature rules below read this table
-- from INSIDE a PERMISSIONS clause. SurrealDB computes permission
-- predicates with permission checks disabled on the nested Options
-- (surrealdb-core `doc/check.rs::process_permissions` does
-- `opt.new_with_perms(false)`), so that subquery sees every row
-- regardless of the self-scoped rule here. The membership test works
-- without the roster ever being readable by a non-admin.
--
-- MUST NEVER join `ssp_protocol::SYNCED_META_TABLES`: the SSP injects NO
-- permission filter for `_00_*` tables (packages/ssp/src/
-- permission_inject.rs returns Ok(None) for them), so syncing this would
-- publish the whole roster unfiltered to any client that registers a
-- query on it.
-- ==================================================
DEFINE TABLE OVERWRITE _00_admin SCHEMAFULL
    PERMISSIONS
      FOR select WHERE user = $auth.id
      FOR create, update, delete NONE;

DEFINE FIELD OVERWRITE user ON TABLE _00_admin TYPE record;
DEFINE FIELD OVERWRITE note ON TABLE _00_admin TYPE option<string>;
DEFINE FIELD OVERWRITE added_at ON TABLE _00_admin TYPE datetime DEFAULT time::now() READONLY;
DEFINE INDEX OVERWRITE idx_admin_user ON TABLE _00_admin COLUMNS user UNIQUE;

-- ==================================================
-- SPOOKY FEATURE FLAG (definitions)
-- Readable and updatable by admins (see _00_admin above), invisible to
-- everyone else — a non-admin's SELECT silently returns zero rows and
-- never learns the table exists, so targeting rules (including
-- allowlisted user records) still never reach an ordinary client.
--
-- create/delete stay root-only: `spky flag create|delete` owns the
-- lifecycle. The DevTools panel only flips `enabled` and edits `rules`,
-- both of which are UPDATEs.
--
-- The membership test is an indexed point lookup on _00_admin
-- (idx_admin_user). The `$auth.id != NONE` guard keeps anonymous live
-- queries out. Keep this predicate byte-identical to the one on
-- _00_user_feature and on the fn::feature::* functions below — if the
-- four ever drift, one gate opens wider than the others.
-- ==================================================
DEFINE TABLE OVERWRITE _00_feature_flag SCHEMAFULL
    PERMISSIONS
      FOR select, update
        WHERE $auth.id != NONE
          AND array::len((SELECT VALUE id FROM _00_admin WHERE user = $auth.id LIMIT 1)) > 0
      FOR create, delete NONE;

DEFINE FIELD OVERWRITE key ON TABLE _00_feature_flag TYPE string;
DEFINE FIELD OVERWRITE description ON TABLE _00_feature_flag TYPE option<string>;
DEFINE FIELD OVERWRITE variants ON TABLE _00_feature_flag TYPE array<string> DEFAULT ['off', 'on'];
DEFINE FIELD OVERWRITE default_variant ON TABLE _00_feature_flag TYPE string DEFAULT 'off';
-- FLEXIBLE: arbitrary per-variant payload keys (set by the CLI / evaluator).
DEFINE FIELD OVERWRITE payloads ON TABLE _00_feature_flag TYPE option<object> FLEXIBLE;
-- Each rule (written by `spky flag`): allowlist =
--   { kind: 'allowlist', variant, users: array<record>, priority }
-- rollout = { kind: 'rollout', variant, percent: int 0..100, priority }.
-- The element is FLEXIBLE so these arbitrary keys are accepted on a SCHEMAFULL
-- table; without it SurrealDB rejects `rules[*].kind` as an unknown field.
DEFINE FIELD OVERWRITE rules ON TABLE _00_feature_flag TYPE array<object> DEFAULT [];
DEFINE FIELD OVERWRITE rules[*] ON TABLE _00_feature_flag TYPE object FLEXIBLE;
DEFINE FIELD OVERWRITE enabled ON TABLE _00_feature_flag TYPE bool DEFAULT true;
DEFINE FIELD OVERWRITE created_at ON TABLE _00_feature_flag TYPE datetime DEFAULT time::now() READONLY;
DEFINE FIELD OVERWRITE updated_at ON TABLE _00_feature_flag TYPE datetime VALUE time::now();
DEFINE INDEX OVERWRITE idx_feature_flag_key ON TABLE _00_feature_flag COLUMNS key UNIQUE;

-- ==================================================
-- SPOOKY USER FEATURE (per-user materialized assignments)
-- Record-token callers can SELECT only their own rows: an ordinary
-- client cannot self-enable a flag, and cannot see anyone else's.
--
-- Writes are open to ADMINS (and root), not to ordinary users. This is
-- load-bearing and must not be "tightened" back to NONE: a SurrealDB
-- custom function is NOT security-definer — `fn::feature::materialize`
-- below runs its UPSERTs under the CALLER's permissions (surrealdb-core
-- computes a function body with the caller's Options; the AuthLimit it
-- applies is a cap, never a grant). With `FOR create, update, delete
-- NONE` an admin calling materialize from the browser would fail on
-- every row.
--
-- An admin being able to write assignment rows is inside the trust they
-- already hold: they can flip the flag those rows are derived from.
-- ==================================================
DEFINE TABLE OVERWRITE _00_user_feature SCHEMAFULL
    PERMISSIONS
      FOR select WHERE user = $auth.id
      FOR create, update, delete
        WHERE $auth.id != NONE
          AND array::len((SELECT VALUE id FROM _00_admin WHERE user = $auth.id LIMIT 1)) > 0;

DEFINE FIELD OVERWRITE user ON TABLE _00_user_feature TYPE record;
DEFINE FIELD OVERWRITE key ON TABLE _00_user_feature TYPE string;
DEFINE FIELD OVERWRITE variant ON TABLE _00_user_feature TYPE string;
DEFINE FIELD OVERWRITE payload ON TABLE _00_user_feature TYPE option<object> FLEXIBLE;
-- When the assignment last CHANGED. A DEFAULT, not `VALUE time::now()`, and
-- writers bump it only when the variant or payload moves (see
-- fn::feature::assign). Every write to this table fires the ingest event in
-- sp00ky.rs, which posts to the SSP inside the transaction (0.5-1 s on
-- Cloudflare) unless the row is unchanged (`WHEN $before != $after`). A
-- `VALUE time::now()` made every re-evaluation a change, so materializing a
-- flag posted once per user even when no assignment moved.
DEFINE FIELD OVERWRITE evaluated_at ON TABLE _00_user_feature TYPE datetime DEFAULT time::now();
DEFINE INDEX OVERWRITE idx_user_feature_user_key ON TABLE _00_user_feature COLUMNS user, key UNIQUE;
-- Every flag-wide read filters on `key` alone: the scheduler's sweep
-- (`SELECT VALUE <string>user FROM _00_user_feature WHERE key = $key`, per flag
-- every 30 s), `fn::feature::materialize`, `spky flag` and the admin pages. The
-- (user, key) index above cannot serve that (key is its second column), so each
-- of them read the whole table: 1.6 s per flag on WhitePawn under SurrealDB 4.0.1.
DEFINE INDEX OVERWRITE idx_user_feature_key ON TABLE _00_user_feature COLUMNS key;
-- fn::feature::assign finds a user's row by (user, key) inside a function
-- body, where SurrealDB 4.0.1 does not use the composite index above for a
-- parameter: without this one it reads every row of the flag through the
-- `key` index, once per user `fn::feature::materialize` assigns.
DEFINE INDEX OVERWRITE idx_user_feature_user ON TABLE _00_user_feature COLUMNS user;

-- Stable hash for percentage rollouts. Combines flag key and user id
-- so the same (flag, user) pair always lands in the same bucket 0..99
-- across deploys. Implementation matches the Rust evaluator in
-- `apps/cli/src/flag.rs::rollout_hash`: SHA-256, then read the first 8
-- hex chars as an unsigned 32-bit integer modulo 100.
--
-- The hex digits are folded by hand rather than cast. SurrealDB 3 removed
-- hex support from the int cast — `<int>'0x5f7bdee4'` fails with "Could
-- not cast into `int`", and `0x5f7bdee4` is no longer even a valid token —
-- so the original one-liner errors on every call. Nothing exercised it
-- before (both Rust evaluators hash themselves and the CLI never called
-- it), which is why it went unnoticed; `fn::feature::materialize` below
-- does call it, so every rollout rule depends on this being correct.
-- `string::split(s, '')` yields empty strings at both ends, hence the
-- filter. The golden vectors in `flag.rs::rollout_hash_matches_golden_vectors`
-- are asserted against this implementation.
DEFINE FUNCTION OVERWRITE fn::feature::hash($key: string, $user_id: string) -> int {
  LET $hex = string::slice(crypto::sha256($key + ':' + $user_id), 0, 8);
  LET $digits = ['0','1','2','3','4','5','6','7','8','9','a','b','c','d','e','f'];
  LET $chars = array::filter(string::split($hex, ''), |$c| $c != '');
  RETURN array::fold($chars, 0, |$acc, $c| $acc * 16 + array::find_index($digits, $c)) % 100;
};

-- ==================================================
-- ADMIN-CALLABLE FEATURE FLAG MUTATIONS
--
-- These exist so the DevTools panel can flip a flag from the browser.
-- `spky flag` does the same work in Rust and does NOT call them.
--
-- Two SurrealDB facts drive the shape of everything below:
--
--   1. DEFINE FUNCTION defaults to PERMISSIONS FULL. Omitting the clause
--      does NOT make a function root-only — it ships a self-service flag
--      editor to every signed-in user. Each function here therefore
--      carries an explicit PERMISSIONS clause, identical to the one on
--      _00_feature_flag / _00_user_feature. (The `fn::job::*` functions
--      in functions_remote_singlenode.surql claim otherwise in a comment;
--      that comment is wrong and is tracked separately.)
--
--   2. A custom function is NOT security-definer: its body runs under the
--      CALLER's permissions. That is why _00_user_feature grants writes to
--      admins, and why the `SELECT VALUE id FROM user` below is subject to
--      the app's own `user` table SELECT rule — see the guard in
--      fn::feature::materialize.
--
-- Root bypasses permission checks entirely, so the CLI and the scheduler
-- are unaffected by the clauses.
-- ==================================================

-- A flag's targeting rules, normalised once so a sweep over every user does
-- not redo it per user. `enabled = false` => no rules, so everyone gets
-- default_variant.
--   rank:  priority ascending, original position as tiebreak, because
--           Rust sorts with the stable `sort_by_key`. 100 is the
--           missing-priority default; the CLI writes 10 (allowlist)
--           and 50 (rollout).
--   users: `rules[].users` holds STRINGS on disk (`flag.rs` pushes
--           Value::String and interpolates the JSON verbatim), so a
--           record-vs-array compare would never match. Cast both
--           sides to string and a hand-written record element works
--           too.
DEFINE FUNCTION OVERWRITE fn::feature::rules($flag: object) -> array {
    LET $rules = IF ($flag.enabled ?? true) { $flag.rules ?? [] } ELSE { [] };
    RETURN array::map($rules, |$r, $i| {
        RETURN {
            rank: (<int>($r.priority ?? 100)) * 100000 + $i,
            kind: $r.kind,
            variant: $r.variant,
            percent: <int>($r.percent ?? 0),
            users: array::map($r.users ?? [], |$x| <string>$x)
        };
    });
}
PERMISSIONS WHERE $auth.id != NONE
    AND array::len((SELECT VALUE id FROM _00_admin WHERE user = $auth.id LIMIT 1)) > 0;

-- The reads and writes of the functions below, kept in functions that call
-- no other `fn::`: in a function that both writes and calls another function,
-- SurrealDB 4.0.1 plans the lookups as scans of the table (fn::feature::assign
-- read every row of a flag per user, so materializing one was quadratic).
-- `spky lint` reports the shape (`lookup-write-with-call`).

-- A flag by key, or NONE.
DEFINE FUNCTION OVERWRITE fn::feature::flag($key: string) -> option<object> {
    RETURN (SELECT * FROM ONLY _00_feature_flag WHERE key = $key LIMIT 1);
}
PERMISSIONS WHERE $auth.id != NONE
    AND array::len((SELECT VALUE id FROM _00_admin WHERE user = $auth.id LIMIT 1)) > 0;

-- Write `$user`'s row for `$key`. Root and system users (the scheduler, the
-- CLI) see every row: find it, then write it by id, because `UPSERT
-- _00_user_feature ... WHERE` inside a function body is a scan of the table
-- on SurrealDB 4.0.1. A record user (an admin in DevTools) cannot SELECT
-- other users' rows, so their lookup finds nothing: for them the UPSERT
-- matches the row through the update permission instead (and under a select
-- rule that is not FULL, 4.0.1 reads the table for their lookups anyway).
-- spky-lint: allow write-where
DEFINE FUNCTION OVERWRITE fn::feature::put($user: record, $key: string, $variant: string, $payload: any) -> string {
    -- `WITH INDEX`: given `user = $user AND key = $key`, SurrealDB 3.3.5 picks
    -- the `key` index and filters every row of the flag (materializing a
    -- 5,000-user flag took 25-42 s), 4.0.1 cannot use the (user, key) index
    -- in a body; through `user` it is one row per flag the user has, on both.
    -- (`spky migrate apply` waits for the index to build before it records the
    -- schema as applied, and fails the apply if the build fails.)
    LET $row = IF $access = NONE {
        (SELECT id, variant, payload, evaluated_at FROM _00_user_feature WITH INDEX idx_user_feature_user
            WHERE user = $user AND key = $key LIMIT 1)[0]
    } ELSE { NONE };
    -- An assignment that did not move is not written at all: rewriting it
    -- byte for byte stored the same row (the ingest event skipped it) but
    -- still paid a write, about 3 ms each on SurrealDB 4.0.1 with WhitePawn's
    -- changefeeds and events, 16 s for a 5,000-user flag.
    IF $row != NONE AND $row.variant = $variant AND $row.payload = $payload AND $row.evaluated_at != NONE {
        RETURN $variant;
    };
    IF $row != NONE {
        UPDATE $row.id
            SET evaluated_at = IF variant = $variant AND payload = $payload AND evaluated_at != NONE
                    { evaluated_at } ELSE { time::now() },
                user = $user, key = $key, variant = $variant, payload = $payload;
    } ELSE IF $access = NONE {
        CREATE _00_user_feature
            SET evaluated_at = time::now(), user = $user, key = $key, variant = $variant, payload = $payload;
    } ELSE {
        UPSERT _00_user_feature
            SET evaluated_at = IF variant = $variant AND payload = $payload AND evaluated_at != NONE
                    { evaluated_at } ELSE { time::now() },
                user = $user, key = $key, variant = $variant, payload = $payload
            WHERE user = $user AND key = $key;
    };
    RETURN $variant;
}
PERMISSIONS WHERE $auth.id != NONE
    AND array::len((SELECT VALUE id FROM _00_admin WHERE user = $auth.id LIMIT 1)) > 0;

-- Drop every assignment of `$key` (a flag that no longer exists).
-- Root and system users (the scheduler, the CLI) see every row: bind the ids
-- and delete them, because `DELETE _00_user_feature WHERE` inside a function
-- body is a scan of the table on SurrealDB 4.0.1. A record user (an admin in
-- DevTools) can SELECT only their own assignment, so their lookup would find
-- and drop that row alone: for them the DELETE matches every user's row
-- through the delete permission, as `fn::feature::put`'s UPSERT does.
-- spky-lint: allow write-where
DEFINE FUNCTION OVERWRITE fn::feature::drop_assignments($key: string) {
    IF $access = NONE {
        LET $ids = (SELECT VALUE id FROM _00_user_feature WHERE key = $key);
        DELETE $ids;
    } ELSE {
        DELETE _00_user_feature WHERE key = $key;
    };
}
PERMISSIONS WHERE $auth.id != NONE
    AND array::len((SELECT VALUE id FROM _00_admin WHERE user = $auth.id LIMIT 1)) > 0;

-- Evaluate `$flag` for ONE user and write their `_00_user_feature` row.
-- Faithful port of the Rust evaluator (`apps/cli/src/flag.rs::evaluate_one`
-- and `apps/scheduler/src/feature_flags.rs::evaluate_one`); the golden
-- vectors pinned in both Rust test suites are asserted against this
-- implementation too, so drift fails a test rather than silently
-- assigning different variants depending on who flipped the flag.
-- `$ranked` is `fn::feature::rules($flag)`.
--
-- An unchanged assignment is rewritten byte for byte: `evaluated_at` comes
-- FIRST in the SET and reads the stored row (a SET expression sees the
-- fields as they are before the assignments that follow it), so it keeps
-- its old stamp unless the variant or payload moves. The row then compares
-- equal, the ingest event's `WHEN $before != $after` skips it, and nothing
-- is posted to the SSP. That is what keeps a sweep over every user cheap:
-- it only pays the SSP round trip for the users whose assignment changed.
DEFINE FUNCTION OVERWRITE fn::feature::assign($flag: object, $ranked: array, $user: record) -> string {
    LET $key = $flag.key;
    LET $uid = <string>$user;

    LET $matched = array::filter($ranked, |$c| {
        RETURN IF $c.variant = NONE { false }
            ELSE IF $c.kind = 'allowlist' { $uid IN $c.users }
            ELSE IF $c.kind = 'rollout' {
                $c.percent > 0 AND fn::feature::hash($key, $uid) < $c.percent
            }
            ELSE { false };
    });

    -- First match wins = lowest rank. Avoids `SELECT … ORDER BY` over an
    -- array, which SurrealDB 3 rejects when the ORDER BY field isn't in
    -- the projection.
    LET $best    = array::min(array::map($matched, |$c| $c.rank));
    LET $win     = array::first(array::filter($matched, |$c| $c.rank = $best));
    LET $variant = IF $win = NONE { $flag.default_variant ?? 'off' } ELSE { $win.variant };
    LET $payload = ($flag.payloads ?? {})[$variant];

    RETURN fn::feature::put($user, $key, $variant, $payload);
}
PERMISSIONS WHERE $auth.id != NONE
    AND array::len((SELECT VALUE id FROM _00_admin WHERE user = $auth.id LIMIT 1)) > 0;

-- Re-evaluate ONE flag for EVERY user and refresh `_00_user_feature`. Only
-- the users whose assignment changed are written for real (and posted to
-- the SSP), see fn::feature::assign. For a change that can only move one
-- user, fn::feature::allow / disallow re-evaluate just that user instead.
DEFINE FUNCTION OVERWRITE fn::feature::materialize($key: string) -> object {
    LET $flag = fn::feature::flag($key);

    -- Unknown/deleted flag: drop the orphaned assignments, mirroring the
    -- load_flag-failed branch of `flag.rs::materialize`.
    IF $flag = NONE {
        fn::feature::drop_assignments($key);
        RETURN { key: $key, found: false, users: 0 };
    };

    LET $ranked = fn::feature::rules($flag);
    LET $users = (SELECT VALUE id FROM user);

    -- The SELECT above runs under the CALLER's permissions (fact 2). Every
    -- shipped schema template uses `FOR create, select WHERE true` on
    -- `user`, but an app that scopes user selects to `id = $auth.id` would
    -- return just the admin, materializing one row and leaving everyone
    -- else on the old variant, with no error. The scheduler stamps the
    -- root-enumerated count each sweep precisely so we can catch that.
    LET $expected = _00_module_state:feature_user_count.count ?? 0;
    IF array::len($users) < $expected {
        THROW "fn::feature::materialize can only see " + <string>array::len($users) + " of "
            + <string>$expected + " users, so it would leave most of them on a stale variant. "
            + "The `user` table's SELECT permission is hiding rows from this admin: widen it, "
            + "or change the flag with `spky flag` instead.";
    };

    FOR $u IN $users {
        fn::feature::assign($flag, $ranked, $u);
    };

    RETURN { key: $key, found: true, users: array::len($users) };
}
PERMISSIONS WHERE $auth.id != NONE
    AND array::len((SELECT VALUE id FROM _00_admin WHERE user = $auth.id LIMIT 1)) > 0;

-- Re-evaluate `$key` for the one user an allowlist edit touched. An edit to
-- `$user`'s allowlist membership cannot change anyone else's variant
-- (allowlist rules match by user, rollouts do not depend on the allowlist),
-- so re-evaluating every user, as these functions once did, wrote and posted
-- one row per user for nothing: on a project with 637 users one
-- fn::feature::allow took over 30 s on Cloudflare. Users who have no row yet
-- (signed up since the flag was last materialized) are not this edit's
-- business; the scheduler sweep fills them in.
--
-- Only `user` records get a row, matching the `SELECT VALUE id FROM user` the
-- full sweep enumerates. Existence is not checked: `record::exists` runs
-- under the caller's select permission, so an app that hides users from an
-- admin would silently skip the very user they asked for.
DEFINE FUNCTION OVERWRITE fn::feature::reassign($key: string, $user: record) -> object {
    LET $flag = fn::feature::flag($key);
    IF $flag = NONE OR record::tb($user) != 'user' {
        RETURN { key: $key, found: $flag != NONE, users: 0 };
    };
    fn::feature::assign($flag, fn::feature::rules($flag), $user);
    RETURN { key: $key, found: true, users: 1 };
}
PERMISSIONS WHERE $auth.id != NONE
    AND array::len((SELECT VALUE id FROM _00_admin WHERE user = $auth.id LIMIT 1)) > 0;

-- Add `$user` to `$key`'s allowlist for `$variant`, then re-evaluate them.
-- Rule shape and priority (10) must stay identical to
-- `apps/cli/src/flag.rs::upsert_allowlist` / PRIORITY_ALLOWLIST. The rule
-- object is rebuilt field-by-field rather than merged, because an
-- allowlist rule only ever carries these four keys.
--
-- This is a read-modify-write over the whole `rules` array (the same shape
-- `spky flag set` uses). Two admins acting on one flag at the same moment
-- therefore collide, but SurrealDB fails the loser with "Transaction
-- conflict ... can be retried" instead of dropping the write, so no entry is
-- silently lost. The DevTools bridge retries on that error
-- (`FlagsAdminService.mutate`); a caller using these functions directly
-- should do the same.
DEFINE FUNCTION OVERWRITE fn::feature::allow($key: string, $variant: string, $user: record) -> object {
    LET $flag = fn::feature::flag($key);
    IF $flag = NONE { THROW "Unknown flag: " + $key };
    IF !($variant IN ($flag.variants ?? [])) {
        THROW "Unknown variant '" + $variant + "' for flag '" + $key + "'";
    };

    LET $uid   = <string>$user;
    LET $rules = $flag.rules ?? [];
    LET $has   = array::len(array::filter($rules, |$r| {
        RETURN $r.kind = 'allowlist' AND $r.variant = $variant;
    })) > 0;

    LET $next = IF $has {
        array::map($rules, |$r| {
            RETURN IF $r.kind = 'allowlist' AND $r.variant = $variant {
                {
                    kind: 'allowlist',
                    variant: $r.variant,
                    users: array::distinct(array::append(array::map($r.users ?? [], |$x| <string>$x), $uid)),
                    priority: $r.priority ?? 10
                }
            } ELSE { $r };
        })
    } ELSE {
        array::append($rules, { kind: 'allowlist', variant: $variant, users: [$uid], priority: 10 })
    };

    UPDATE $flag.id SET rules = $next;
    RETURN fn::feature::reassign($key, $user);
}
PERMISSIONS WHERE $auth.id != NONE
    AND array::len((SELECT VALUE id FROM _00_admin WHERE user = $auth.id LIMIT 1)) > 0;

-- Remove `$user` from every allowlist rule on `$key`, then re-evaluate them.
-- Mirrors `spky flag unset --for-user`: the rule is kept (possibly with an
-- empty `users`), only the membership goes.
DEFINE FUNCTION OVERWRITE fn::feature::disallow($key: string, $user: record) -> object {
    LET $flag = fn::feature::flag($key);
    IF $flag = NONE { THROW "Unknown flag: " + $key };

    LET $uid  = <string>$user;
    LET $next = array::map($flag.rules ?? [], |$r| {
        RETURN IF $r.kind = 'allowlist' {
            {
                kind: 'allowlist',
                variant: $r.variant,
                users: array::filter(array::map($r.users ?? [], |$x| <string>$x), |$x| $x != $uid),
                priority: $r.priority ?? 10
            }
        } ELSE { $r };
    });

    UPDATE $flag.id SET rules = $next;
    RETURN fn::feature::reassign($key, $user);
}
PERMISSIONS WHERE $auth.id != NONE
    AND array::len((SELECT VALUE id FROM _00_admin WHERE user = $auth.id LIMIT 1)) > 0;

-- ==================================================
-- SPOOKY APP RELEASE (per-frontend "current version" announcements)
-- One row per frontend app, keyed by name (_00_app_release:<app>). Written
-- root-only: `spky deploy` UPSERTs it after every successful frontend deploy
-- (version = the frontend's package.json version), the git-linked builder
-- mirrors that, and `spky release` sets it manually. Readable by everyone
-- (incl. anonymous live queries) so running clients can compare against their
-- built-in version and offer/force a reload. cache_bust asks the client to
-- clear caches on that reload; mandatory means reload/update without asking.
-- Synced to clients via the explicit ingest-notify events in sp00ky.rs (the
-- _00_user_feature path) - _00_ tables are excluded from the snapshot clone.
-- ==================================================
DEFINE TABLE OVERWRITE _00_app_release SCHEMAFULL
    PERMISSIONS
      FOR select FULL
      FOR create, update, delete NONE;

DEFINE FIELD OVERWRITE app ON TABLE _00_app_release TYPE string;
DEFINE FIELD OVERWRITE version ON TABLE _00_app_release TYPE string;
DEFINE FIELD OVERWRITE cache_bust ON TABLE _00_app_release TYPE option<bool>;
DEFINE FIELD OVERWRITE mandatory ON TABLE _00_app_release TYPE option<bool>;
DEFINE FIELD OVERWRITE released_at ON TABLE _00_app_release TYPE datetime DEFAULT time::now();

-- ==================================================
-- QUERY ALLOWLIST
-- One row per (app, version): the query shapes that release's query module
-- produces, generated by `spky generate` from `clientTypes[].queries` and
-- published by `spky deploy` / `spky release` / `spky dev`. The SSP (root)
-- reads the union of every row and refuses (or, under `warn`, logs) a view
-- registration whose shape is not in it; see `sync.queryAllowlist`. The
-- writer keeps the current and the previous version per app so a rollout
-- never refuses the release still loaded in open tabs. Root-only: nothing a
-- client ever reads, and not a synced meta table (it never enters the
-- circuit; its ingest-notify event only tells the SSPs to reload).
-- ==================================================
DEFINE TABLE OVERWRITE _00_query_allowlist SCHEMAFULL PERMISSIONS NONE;

DEFINE FIELD OVERWRITE app ON TABLE _00_query_allowlist TYPE string;
DEFINE FIELD OVERWRITE version ON TABLE _00_query_allowlist TYPE string;
DEFINE FIELD OVERWRITE source_hash ON TABLE _00_query_allowlist TYPE string;
DEFINE FIELD OVERWRITE entries ON TABLE _00_query_allowlist TYPE array<object>;
DEFINE FIELD OVERWRITE entries.*.name ON TABLE _00_query_allowlist TYPE string;
DEFINE FIELD OVERWRITE entries.*.surql ON TABLE _00_query_allowlist TYPE string;
DEFINE FIELD OVERWRITE entries.*.whereMode ON TABLE _00_query_allowlist TYPE string
    ASSERT $value IN ['static', 'any'];
DEFINE FIELD OVERWRITE entries.*.prewarm ON TABLE _00_query_allowlist TYPE option<bool>;
DEFINE FIELD OVERWRITE released_at ON TABLE _00_query_allowlist TYPE datetime DEFAULT time::now();

-- ==================================================
-- SPOOKY SCHEMA STATE
-- Stores a hash of the last-applied assembled internal schema and remote
-- functions blob, so spky migrate/deploy can skip re-applying them when the
-- desired state is byte-identical to what is already on the server. Rows are
-- keyed by id: internal (meta tables + per-table events) and remote_fns (the
-- remote-functions blob). See apply_internal_schema and
-- apply_remote_functions_if_changed in apps/cli/src/migrate.rs. Mirrors the
-- client-side _00_schema/local-migrator.ts hash-skip pattern.
-- ==================================================
DEFINE TABLE OVERWRITE _00_schema_state SCHEMAFULL PERMISSIONS NONE;
DEFINE FIELD OVERWRITE hash ON TABLE _00_schema_state TYPE string;
DEFINE FIELD OVERWRITE updated_at ON TABLE _00_schema_state TYPE datetime VALUE time::now();
-- The CLI version that recorded the row (`spky migrate` refuses to push over a
-- schema a newer CLI recorded). option<>: rows and CLIs from before it.
DEFINE FIELD OVERWRITE cli_version ON TABLE _00_schema_state TYPE option<string>;
-- Unix seconds of that CLI's release commit (CI builds only): two release
-- lines of one version (beta, canary) are ordered by it, not by name.
DEFINE FIELD OVERWRITE cli_commit_time ON TABLE _00_schema_state TYPE option<int>;

-- ==================================================
-- SPOOKY HEARTBEAT (e2e sync-pipeline probe)
-- One row (_00_heartbeat:probe), UPSERTed by the scheduler's heartbeat loop.
-- Its hand-written mutation event in sp00ky.rs posts to /ingest, so every
-- probe write exercises the full pipeline: DB event -> scheduler ingest ->
-- WAL -> broadcast -> SSP circuit step. The SSP records the last hb_seq it
-- saw and the scheduler polls that back to measure end-to-end latency.
-- NOT in SYNCED_META_TABLES: excluded from snapshot clones and bootstrap
-- hashes by design (adding it would force a lockstep scheduler+SSP deploy).
-- ==================================================
DEFINE TABLE OVERWRITE _00_heartbeat SCHEMAFULL PERMISSIONS NONE;
DEFINE FIELD OVERWRITE hb_seq ON TABLE _00_heartbeat TYPE int DEFAULT 0;
DEFINE FIELD OVERWRITE sent_at ON TABLE _00_heartbeat TYPE datetime VALUE time::now();

-- ==================================================
-- SPOOKY HEARTBEAT ROLLUP (bounded latency time series)
-- One row per hour (_00_heartbeat_rollup:[<epoch-hour>]), advanced with
-- atomic `+=` UPSERTs from the scheduler's heartbeat loop — 24 rows/day,
-- mirrors the _00_run_rollup pattern. No mutation events (plain _00_ table),
-- so writing results here cannot re-trigger the probe's own ingest.
-- avg = sum_ms / ok; failures leave last_e2e_ms untouched. The probe loop
-- prunes rows older than 90d once a day.
-- ==================================================
DEFINE TABLE OVERWRITE _00_heartbeat_rollup SCHEMAFULL PERMISSIONS NONE;
DEFINE FIELD OVERWRITE bucket ON TABLE _00_heartbeat_rollup TYPE datetime;
DEFINE FIELD OVERWRITE count ON TABLE _00_heartbeat_rollup TYPE int DEFAULT 0;
DEFINE FIELD OVERWRITE ok ON TABLE _00_heartbeat_rollup TYPE int DEFAULT 0;
DEFINE FIELD OVERWRITE sum_ms ON TABLE _00_heartbeat_rollup TYPE int DEFAULT 0;
DEFINE FIELD OVERWRITE max_ms ON TABLE _00_heartbeat_rollup TYPE int DEFAULT 0;
DEFINE FIELD OVERWRITE last_e2e_ms ON TABLE _00_heartbeat_rollup TYPE option<int>;
DEFINE FIELD OVERWRITE last_ok_at ON TABLE _00_heartbeat_rollup TYPE option<datetime>;
DEFINE FIELD OVERWRITE updated_at ON TABLE _00_heartbeat_rollup TYPE datetime VALUE time::now();
DEFINE INDEX OVERWRITE idx_heartbeat_bucket ON TABLE _00_heartbeat_rollup COLUMNS bucket;

-- Bounded slow sync-operation evidence. Separate from expiring _00_query rows.
-- One record, slow_operations, holds at most 100 sanitized samples.
-- No sync events: this private _00_ table must never enter the data plane.
DEFINE TABLE OVERWRITE _00_sync_evidence SCHEMALESS PERMISSIONS NONE;
