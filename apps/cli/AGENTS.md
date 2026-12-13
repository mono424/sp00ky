# `@spooky-sync/cli` (`spky`) — agent guide

## What this package is

The sp00ky toolchain. A Rust binary (`spky`) plus a thin npm wrapper. It parses `.surql` schemas, emits typed `schema.gen.ts` (and `.dart`), runs migrations, manages buckets and API backends, drives the local dev environment, and orchestrates Sp00ky Cloud deployments.

## Binary

```
spky <subcommand> [flags]
```

Installed via `npx @spooky-sync/cli` or globally as `spky`; a scaffolded project has it as a dependency, so run it as `npx spky`. The `bin` field in `package.json` is `spky`, *not* `sp00ky`.

## Project layout it expects

```
your-app/
├── sp00ky.yml              # config: schema path, generated outputs, backends, buckets
├── schema/
│   └── schema.surql        # source of truth — your domain model
├── src/
│   └── schema.gen.ts       # GENERATED — never hand-edit
└── migrations/             # GENERATED migrations; modified files are tracked by checksum
```

`spky` finds `sp00ky.yml` in the current directory by default; pass `--config <path>` to override.

## Running it as an agent: always pass `-y`

You are almost certainly running on a **pseudo-terminal**. The CLI sees a terminal, renders its
prompt, and waits forever for a keypress you cannot send. Pass `-y` / `--yes` (any subcommand, any
position; `SPKY_YES=1` also works) and nothing blocks:

- **Consent prompts** ("Apply pending migrations to this PRODUCTION database?", "Restart SurrealDB?",
  "Overwrite?") are answered **yes**, and the answer is printed so your log shows what you agreed to.
- **Preference prompts** ("Initialize git?", "Create a backup before resetting?") take their
  **default**, never a blanket yes.
- **Menus** in `spky dev` (schema drift, pending migrations) take their unattended path: continue
  with drift, auto-apply pending migrations.
- **Guided flows** (login, project picker, billing) do not open. They stop and print the exact
  command or env var to use instead, e.g. `SP00KY_CLOUD_PROJECT` or `slug:` in `sp00ky.yml`.

Two operations are **not** covered by `-y`, on purpose, because they cannot be undone:
`spky project destroy` and `spky backup reset`. They need `--confirm <project-slug>`, spelled
correctly. Do not reach for these unless the user asked for exactly that, by name.

Without `-y` and without a terminal, a consent prompt **refuses** rather than proceeding, and the
error names the flag. If you see "No terminal to ask on", that is this.

## Subcommands an app developer/agent uses most

- **`spky generate` / `spky gen`** — read `sp00ky.yml`, parse all `.surql`, emit `schema.gen.ts` (and Dart equivalents per config). **Run this after every schema edit.**
- **`spky migrate create <name>`** — diff current schema against the last applied migration and emit a new `.surql` migration file.
- **`spky migrate apply`** — apply pending migrations against the configured database. `--fix-checksums` updates stored checksums for legitimately-modified migration files. `--mode` defaults to `mode` in `sp00ky.yml`. Against a self-hosted database pass `--endpoint <ssp or scheduler URL as SurrealDB reaches it> --secret <SPKY_AUTH_SECRET>`: that also installs the `$sp00ky_endpoint` / `$sp00ky_secret` params the sync events post to, without which every write to a synced table fails.
- **`spky migrate status`** — show pending vs applied vs modified-but-applied migrations.
- **`spky migrate fix [--fix-checksums]`** — repair schema drift / checksum mismatches.
- **`spky verify [--fix]`** — confirm SSP/scheduler snapshot matches upstream SurrealDB, and print the scheduler's own drift verdict (`/health/snapshot` `drift`). `--fix` re-clones the scheduler replica when its counts are off, otherwise forces every SSP to re-bootstrap. The scheduler runs the same count check itself at startup and after each snapshot drain, repairs a drifted table in place by default, and re-clones only when a repair cannot fix it (`SPKY_DRIFT_AUTO_RECLONE`). Tables added, changed or removed upstream are picked up by a running scheduler and SSP without a restart or re-clone.
- **`spky lint`** — validate `sp00ky.yml` and referenced files exist, and warn about statements in the app's `DEFINE EVENT` / `DEFINE FUNCTION` bodies that SurrealDB 4.0.1 runs as table scans (`where-on-event-value`, `write-where`, `inside-param`, `composite-index`, `lookup-write-with-call`) and about `FOR select WHERE true` (write `FULL`), each with its rewrite (`src/query_lint.rs`). A `-- spky-lint: allow <rule>` comment above a DEFINE silences a rule for that definition. `spky doctor` reports the same as the `body-index-scans` warning.
- **`spky dev [--apply-migrations] [--clean] [--verbose]`** — boots a local SurrealDB + SSP + scheduler stack via Docker. `--clean` wipes SSP/scheduler state but preserves user data in SurrealDB. Startup renders as step lines via `src/ui.rs` (indicatif/console; plain lines when not a TTY); after "ready" only ERROR/crash-looking lines (infra and app streams) show unless `--verbose` / `SPKY_VERBOSE=1`. A bare `logLevel` is scoped to sp00ky crates by `backend::scoped_rust_log`.
- **`spky init [NAME] [--template solid|react] [--schema empty|minimal|example] [--kind full|schema] [--codegen ...] [--pm npm|pnpm|bun] [--no-git] [--no-install] [--agent]`**: scaffold a new project in `./NAME` (`.` = here). `src/create.rs`: `resolve` turns flags (plus `Ask` answers, only when someone is at a terminal) into an `InitPlan`; `scaffold` writes the tree with no prompts; `run` generates types, installs, creates the first migration (Docker only), runs `git init` and prints next steps. A flag value is never prompted; with `--agent`, `--yes` or no TTY on stdin/stdout nothing is prompted and a missing NAME is an error. `--agent` = no splash/ANSI, progress on stderr, Markdown next steps on stdout. Templates: `src/templates/app/{common,solid,react}`; everything outside `apps/app` is shared. The scaffold writes `apps.web` (npm dev script in `apps/app`, `deploy.static`), `AGENTS.md` (via `agents::render_project`) and a `CLAUDE.md` that imports it. A non-empty existing directory is never replaced unattended. (`spky create` is a removed alias that only prints a migration hint.)
- **`spky check [--json]`**: the agent loop (`src/check.rs`): config validates, schema parses and builds, TypeScript types regenerated when stale, app `tsc --noEmit` (the app's `node_modules/.bin/tsc`), and migration drift via the ephemeral SurrealDB (`skip` without Docker). JSON: `{"ok", "checks": [{"name", "status": "pass|fail|skip", "message", "hint"?, "file"?, "line"?}]}`; exit 1 on any fail.
- **`spky bucket add`** / **`spky api add`** — append a bucket or backend definition to `sp00ky.yml`.
- **`spky mcp`** — start the bundled `@spooky-sync/devtools-mcp` server (so AI assistants can introspect the running app). Its `token` / `tokens` / `revoke` / `install` subcommands manage credentials for the separate Sp00ky Cloud MCP server. A deployed scheduler also serves its own MCP server for operator actions; see `docs/reference/mcp.mdx`.
- **`spky admin list|add <user>|remove <user>`** — manage the `_00_admin` roster. Roster members can sign in to the scheduler's operator dashboard and administer feature flags. `add` takes an optional `--note`.

## Deployment subcommands

These are top level, not under a `cloud` prefix. `spky cloud ...` was removed and now only
prints a migration hint.

`spky login | logout | deploy | claim | release | status | stats | logs | restart | push | scale | backup | env | domain | link | team | billing | token | project | notice`.
See `spky <command> --help`. Most app code agents touch never need these.

The default control plane is `https://api-stg.sp00ky.cloud` (`DEFAULT_API_URL` in `src/cloud.rs`;
`api.sp00ky.cloud` has no DNS yet). `SP00KY_CLOUD_API` or `cloudApi:` in `sp00ky.yml` override it.

**Free previews and the agent path** (control plane side: `docs/22-preview-tier.md` in spooky-cloud):

- **Sign-in in two halves.** Without a terminal (and not under `CI`), a command that needs
  credentials does not fail at once: `finish_sign_in_unattended` either polls a sign-in saved in
  `~/.sp00ky/pending-login.json` for up to 90 s, or requests a device code, saves it, opens the
  browser and stops with the link. `spky login --no-wait` and `spky init --agent`
  (`cloud::start_sign_in`, shown at the top of the agent's next steps) only start one. Under `CI`
  the old refusal stays: use `SPOOKY_API_KEY`.
- **`spky deploy` creates a preview** (`ensure_deploy_project` / `create_preview`) when no project is
  configured (`slug:` / `SP00KY_CLOUD_PROJECT`), nobody is at a terminal and `CI` is unset:
  `POST /v1/projects {"plan":"preview"}` (the slug is generated), then `with_config_slug` writes
  `slug:` into `sp00ky.yml` after the leading comments. At a terminal the plan picker offers
  "Free preview" first (not when a slug was chosen). After a preview's deploy it prints
  `preview.expires_at`; `--json` gains `preview: {expires_at, keep}`. At a terminal, every deploy
  with an app URL prints a QR code of it (`qr_lines`).
- **`spky claim [--no-wait]`**: `POST /v1/projects/{id}/claim`, print the `checkout_url`; at a
  terminal open it and poll the project until `plan` is `payg` (30 min).
- Preview refusal codes (`preview_*`, `github_*`, `previews_disabled`, `not_owner`, ...) are shown
  as the control plane's own sentence (`format_api_error`).

Two that come up when a deployment misbehaves:

- **`spky restart [TARGET...] [--upgrade] [--clean] [--surreal] [--all-backends] [-y]`** —
  recreate containers. Targets are roles (`db`, `scheduler`, `ssp`, `frontend`) or an app
  name; with none it restarts the scheduler and SSPs. `--upgrade` pulls the latest scheduler
  and SSP images, `--clean` wipes the scheduler's volume (replica and WAL, not SurrealDB
  data). `-y` (the global flag, see above) confirms the SurrealDB prompt; without it and without
  a terminal the restart is refused.
- **`spky migrate prod -y`** — apply pending migrations plus the internal Sp00ky schema to the
  deployment, without a full deploy. `-y` confirms the production gate, which otherwise refuses
  when there is no terminal. Set `SPKY_DB_HTTP_TIMEOUT_SECS` if the internal schema step times out.

## Schema annotations the parser recognizes

In your `.surql` source, comment annotations attached to `DEFINE FIELD` / `DEFINE TABLE` change codegen output:

- `-- @crdt text` / `-- @crdt prosemirror` (above a `DEFINE FIELD ... TYPE string`), optionally with `-- @cursor`: a collaborative Loro field. `crdt_schema::expand` (run by every schema pipeline: server schema, events, internal schema, client schema) rewrites the field into a server-written plain-text mirror (`DEFAULT ''` plus a VALUE guard that keeps `$before` for any record-user write) and generates, per parent `P`: `P__crdt_log` (append-only edit log; create follows P's update rule and select P's select rule, both rebased through the `doc` link on the AST by `rebase_permission`; update/delete NONE; impersonation sessions may not create), `P__crdt_presence` (`@cursor` only), the `<field>__crdt` fold stamp on `P`, a cleanup event, and the shared `_00_crdt_doc` (canonical snapshots, SSP-only) and `_00_crdt_peer` (peer id ownership). It refuses a non-string type, a VALUE/ASSERT on the field, nested fields, relation tables, reserved names (`*__crdt_log`, `*__crdt_presence`, `_00_crdt_doc`, `*__crdt` fields) and the `surrealism` deploy mode. Clients edit through `useCrdtField`; the column itself is readable and filterable like any string. Design: `docs/crdt-v2.md`.
- `-- @parent` is RETIRED (`annotations::RETIRED_ANNOTATIONS`): it marked the link a child's hash folded into, for the hash-event sync DBSP replaced in January 2026, and nothing has read it since. The parser warns and treats it as an ordinary comment. Owner fields are plain record links the app sets in the create and PERMISSIONS check.
- `-- @nosync` (above a `DEFINE TABLE`) — marks a table as server-only: it is omitted from generated types and relations (and any `record<...>` link pointing at it is dropped), no sync events are emitted for it, and the scheduler/SSP exclude it from snapshots and bootstrap. The table still lives in the main DB and is still backed up. The CLI bakes a `COMMENT 'sp00ky:nosync'` marker onto the server-side `DEFINE TABLE` so the runtime services detect it via `INFO FOR DB`. Distinct from `PERMISSIONS FOR select WHERE false`, which only locks reads — a permission-locked table is still synced.
- `-- @nosync` (above a `DEFINE FIELD`) — marks a single field server-only: omitted from generated types and from the client's local cache schema, omitted from sync event payloads, and omitted from the scheduler replica and SSP bootstrap row scans. **Not a read barrier**: a client's down-sync `SELECT` still returns the column over the wire, and it is only discarded on arrival (`cleanRecord`). For real secrecy use `PERMISSIONS FOR select WHERE false` on the field, or move it to a `@nosync` table.
- `-- @opaque` (above a `DEFINE FIELD`) — the field IS synced to the client (it stays in generated types and the local cache, flagged `opaque: true` on the column) but no server-side component stores the value. Intended for large blobs you render but never query on. Because nothing holds the value it cannot be evaluated: using it in `where`/`orderBy`/a join throws in the query builder and is rejected with a 400 at SSP registration, and a schema whose `PERMISSIONS` or `DEFINE INDEX` references one fails to build. Delivery works because sync payloads carry ids + versions, not field values — the client reads the row body straight from SurrealDB.

Both field-level exclusions (`@nosync`, `@opaque`) get `COMMENT 'sp00ky:opaque'` baked onto the server `DEFINE FIELD` (`schema_builder::add_opaque_field_markers`). The scheduler replica and the SSP bootstrap read that marker from `INFO FOR TABLE` and turn it into a `SELECT * OMIT ...` projection. Both halves are required: skipping a field from the ingest payload while the bootstrap still loads it makes the SSP circuit and the scheduler replica disagree about the row's key set permanently (the replica applies updates with `MERGE`, the circuit replaces the whole row), which shows up as an unfixable `spky verify` mismatch. A `@crdt` field is not excluded (its mirror is an ordinary synced column) unless it also carries `@opaque`; the generated log's `data` and presence `state` columns are `@opaque` with the marker baked in, because the internal-schema step re-applies those definitions without the marker pass.

Example:
```sql
DEFINE TABLE thread SCHEMAFULL ...;

-- @crdt prosemirror
-- @cursor
DEFINE FIELD content ON TABLE thread TYPE string;

DEFINE FIELD author ON TABLE thread TYPE record<user>;

-- @opaque
DEFINE FIELD preview_png ON TABLE thread TYPE option<bytes>;

-- @nosync
DEFINE TABLE audit_log SCHEMALESS;
```

A descriptor must sit directly above its statement (no blank line between). One that attaches to nothing is warned about, not silently dropped (`annotations::warn_unattached_annotations`). A descriptor is the marker alone plus at most one value token (`-- @crdt text`); a longer comment that merely starts with a marker name is prose, not an annotation, and `-- @nosync true` is refused with a warning.

## Room relay (`relay:` in `sp00ky.yml`)

`relay: true` (or `relay: { image: ... }`, on unless `enabled: false`) runs the room relay (`apps/relay`, image `mono424/spooky-relay` at the tag of this CLI's release channel) for the client's `channels.share`. It is not a service of its own in the CLI: `Sp00kyConfig::expand_relay` (`backend.rs`, called by `parse_config_with_includes`) turns the key into a `type: docker` app named `spky-relay` (`RELAY_APP`) with port 8668, `healthcheck: /health`, `deploy: { expose: true }` and, for dev, `SPKY_DB_URL=http://surrealdb:8000`. So every path that walks docker apps handles it unchanged: `spky dev` starts container `sp00ky-dev-spky-relay` with the other docker apps, `spky deploy` pulls the image and ships it as an exposed backend at `{slug}-spky-relay.<domain>`. Added on top: `SPKY_RELAY_URL` / `VITE_SPKY_RELAY_URL` (`ws://localhost:8668/room`) in the dev env of every app and a "Relay" row in the ready banner (`dev.rs`), `VITE_SPKY_RELAY_URL=wss://{slug}-spky-relay.<domain>/room` as a frontend build arg on deploy (`derive_relay_ws_endpoint` in `cloud.rs`; a user value wins), and, on a Cloudflare project (no containers), no `spky-relay` app at all: the relay is ssp-cf's `RelayDo` Durable Object in the project's own Worker (`apps/ssp-cf/js/relay.mjs`, protocol v1 unchanged), and the static build gets `VITE_SPKY_RELAY_URL=wss://{slug}.db.<domain>/room` (`derive_cf_relay_url`; a user value wins). The control plane binds it as `RELAY` with Durable Object migration v2 (`spooky-cloud` `internal/runtime/cloudflare_relay.go`). The name is the platform's, not the project's: it was `relay` in 1.0.0-beta.9 and met a project's own stream relay, so a user app named `relay` now lives beside it. The cloud's git-linked builder does the same expansion (`spooky-cloud` `internal/linking/relay.go`): keep the two in step. Docs: `/docs/reference/config#relay`, `/docs/reference/relay`.

**Reserved app names.** Every public host of a project is `{slug}-{name}.<domain>`, the platform's own among them, so `backend.rs` keeps two kinds of name out of `apps:`. `RESERVED_APP_PREFIX` (`spky-`) is the namespace of the services sp00ky runs for a project (`spky-relay` so far): `refuse_reserved_app_names`, called by `parse_config_with_includes` before `expand_relay`, bails on any app under it, with `relay:` on or off. A new platform service takes a name there, never a plain word. `PLATFORM_HOSTS` (`db`, `admin`, `pool`: the database, the scheduler's admin plane, the pool listener) are refused by `validate_manifest` (`spky lint`, `spky deploy`) for an app that gets a public host (`AppConfig::public_on_deploy`: a deployed frontend, or `deploy.expose`); a private or `devOnly` app may use them. The control plane enforces the same in `pkg/models/appnames.go` (400 `reserved_app_name`).

## Docker dev apps (`type: docker`)

Besides `backend`/`frontend` apps, `sp00ky.yml` can declare `type: docker` apps —
containers `spky dev` runs alongside SurrealDB/SSP/scheduler on the
`sp00ky-dev-net` network (each reachable from the others by its app **name**, via
a `--network-alias`). Use `scope: devOnly` for local-only sidecars: never
deployed, and they skip the backend spec/method/deploy validation.

Fields:

- `image` (required) — image to run, e.g. `bluenviron/mediamtx:latest` or `golang:1.22`.
- `ports` — published to the host: `[1935, "8189/udp", "3000:8080"]` (a bare value maps the same port host:container; `/udp` suffix preserved).
- `args` — appended after the image (the container command), e.g. `["go", "run", "."]`.
- `env` — same forms as other apps (inline map / dotenv path / vault). User values **override** the auto-injected `SPKY_*` vars. `${PROJECT_DIR}` (the absolute dir of `sp00ky.yml`) is expanded in values.
- `volumes` — bind/volume mounts (`-v`), e.g. `["/var/run/docker.sock:/var/run/docker.sock", "${PROJECT_DIR}/../..:/src", "gomod:/go"]`. `${PROJECT_DIR}` is expanded in the host portion (Docker normalizes `..`).
- `workdir` — working directory inside the container (`-w`).
- `dependsOn` — names of other docker apps that must be **ready** before this one starts; `spky dev` starts apps in dependency order. Validated at config load — an unknown name, a self-dependency, or a **cycle** is a hard error (`spky lint` reports it).
- `healthcheck` — an HTTP path (e.g. `/health`) polled on the app's first published host port until it returns 200. Lets a dependency signal real readiness so `dependsOn` waits for "up", not just "container started". Without it, a dependency counts as ready once its container is running.

Containers run as `sp00ky-dev-<name>` with `--rm` and are killed on Ctrl-C.
`dependsOn`/`healthcheck` are `spky dev` concerns; the cloud deploy path ignores
them (and `cloudOnly` docker apps are skipped by `spky dev`).

Example — a relay built from source via `go run`, and a publisher that waits for it:
```yaml
apps:
  relay:
    type: docker
    scope: devOnly
    image: golang:1.22
    workdir: /src/apps/relay
    args: ["go", "run", "."]
    ports: [3670]
    healthcheck: /health
    volumes:
      - "${PROJECT_DIR}/../..:/src"
      - "gomod:/go"
  publisher:
    type: docker
    scope: devOnly
    image: golang:1.22
    workdir: /src/apps/publisher
    args: ["go", "run", "."]
    dependsOn: [relay]          # started only after relay's /health returns 200
    volumes:
      - "${PROJECT_DIR}/../..:/src"
      - "gomod:/go"
```

## Worker backends (`apps.<name>.worker`)

A `type: backend` app with a `worker:` block runs, on a Cloudflare project, as a Dynamic Worker
inside the project's SSP Worker instead of a Docker container. It is still a sp00ky backend: it
needs `spec` and an outbox `method` with a `table`, and jobs reach it at `worker://<name>` (the SSP
POSTs the payload as JSON, with `Authorization: Bearer <auth.token>` when `auth` is set). Only the
paths in `expose` are public, on `https://<slug>.<domain>`. Keys: `entry` (required),
`compatibilityDate` (default `2026-10-01`), `compatibilityFlags`, `textModules` (globs imported as
strings), `cpuMs` (1..300000), `ai` (env binding for Workers AI), `workflows: [{binding, class}]`
(Cloudflare Workflows; the class is exported from the entry), `expose` (trailing `*` = prefix).

A backend's own `workflows: [{binding, class}]` (not under `worker`) declares durable workflows on
sp00ky's engine (`@spooky-sync/backend`, every host). `AppConfig::validate_durable_workflows`
requires an outbox `method` with a `table` and identifier-shaped, unique bindings (also against
`worker.ai` / `worker.workflows`); it runs for `devOnly` backends too. `AppConfig::spky_app_vars`
injects `SPKY_OUTBOX_TABLE` into the backend's env in `spky dev`, VM deploys and Worker backends.
The `_00_wf_instance` / `_00_wf_step` / `_00_wf_event` tables ship in `src/schedule_tables.surql`.

- Validation (`WorkerDeployConfig::validate`, `AppConfig::validate_worker` in `src/backend.rs`):
  `hosting: external` and `runOn` are refused; bindings must not repeat. `spky lint`
  (`Sp00kyConfig::worker_lint`) errors on a missing `entry` and warns on `baseUrl` (unused on
  Cloudflare, though `spky dev` uses it), on `expose` overlapping a spec path, and on a manifest
  that can only target VMs.
- `spky deploy` on a Cloudflare project (`deploy_worker_backend_cloudflare` in `src/cloud.rs`)
  bundles `entry` with a pinned `npx esbuild` (platform neutral; `node:*`, `cloudflare:*` and, under
  `nodejs_compat`, bare Node builtins stay external), uploads it by sha256, and sends
  `worker_backends` in the deploy body. On a VM project the block is ignored with a warning and the
  Dockerfile path runs.
- The backend's env (the `SPKY_*` base plus its own `env`, vault resolved) reaches it as plain
  strings. No other Cloudflare bindings. `spky dev` does not run it under workerd: it runs from its
  `dev` command at its `baseUrl`, like any backend.
- Runtime side: `apps/ssp-cf/js/host.mjs`. User docs: `docs/backend/workers.mdx` on the site.

## Sync transport (`sync.transport`)

`sync.transport: changefeed` changes what the schema pipeline emits, in three
places that must agree: `sp00ky::generate_sp00ky_events` keeps the
`_00_version` bookkeeping but drops the `http::post` (`post_ingest`),
`schema_builder::add_changefeed_clauses` puts `CHANGEFEED <retention> INCLUDE
ORIGINAL` on every synced `DEFINE TABLE` in the desired schema (after
`COMMENT`, before `PERMISSIONS`, the order SurrealDB renders, or `schema
diff` sees a phantom change forever), and `migrate::apply_internal_schema`
emits `ALTER TABLE IF EXISTS ... CHANGEFEED` for every synced user table after
the events (a user migration's `DEFINE TABLE OVERWRITE` without the clause
drops the feed; the ALTER puts it back on every deploy) plus `REMOVE EVENT
_00_dbsp_cleanup`. `backend::sync_settings_for(config_path)` is the single
reader of the setting. The scheduler/SSP get `SPKY_INGEST_TRANSPORT` through
`deployment.env` (cloud) or the dev launch specs. Retention must be in
SurrealDB's rendered form (`1d`, not `24h`): `valid_changefeed_retention`.

"Synced" means every user table that is not `@nosync`, **including `TYPE RELATION`
tables**: `schema_builder::table_takes_changefeed` is the one predicate, and it has
to agree with `Replica::discover_sync_tables`, which clones and drift-checks every
table that does not carry the `sp00ky:nosync` marker. Relations used to be left out
of the events and the feed while staying in the replica and the SSP bootstrap, so a
live query over an edge table never updated. An edge's `in`/`out` are implicit (not
in `table.fields`), so `sp00ky::relation_endpoints` adds them to the ingest payload.
The same marker is re-asserted next to the changefeed ALTER
(`schema_builder::nosync_alter_statements`), for the same reason.

Both halves are also applied at the moment a migration defines a table, not only by the
pass after it: `migrate::SyncIdentity::complete` rewrites each migration's `DEFINE TABLE`
with the clause and the marker as `LegacyEngine` applies it (`migrate::apply_completing`).
Without that, rows written between a migration and the internal-schema pass landed in a
table with no feed. The ephemeral schema-diff replay still uses the verbatim
`migrate::apply`, so a completed clause never reads as drift, and the recorded checksum
is always the committed file's.

## Common gotchas

- **`schema.gen.ts` must be regenerated after every `.surql` change.** `spky generate`. CI typically asserts no drift.
- **Migrations are checksum-tracked.** Editing a previously-applied migration file won't silently re-run; `spky migrate status` flags it. Use `--fix-checksums` only when you're sure the change is semantically a no-op.
- **`sp00ky.yml` is the entry point.** The CLI never crawls for `.surql`; everything is wired explicitly through the config.
- **Generation modes matter.** The `--mode` flag (`singlenode`, `cluster`, `surrealism`) changes what the generated client connects to. Default is `singlenode` (HTTP to a single SSP). `surrealism` embeds the WASM stream processor in-browser.
- **Schema downgrade guard.** `record_schema_hash` stores `cli_version` (`env!("CARGO_PKG_VERSION")`) on `_00_schema_state`, and `migrate::guard_schema_downgrade` reads it before anything is written (`Sp00kyEngine::apply` for `migrate apply`/`prod`, `apply_remote_fns_and_internal_schema` for deploy and restore, `dev.rs` for `spky dev`). A newer stored version (semver precedence, `parse_version`) refuses with both versions and the fix, unless `--allow-schema-downgrade` / `SPKY_ALLOW_SCHEMA_DOWNGRADE`; on a local URL or under `spky dev` it only warns; missing or unparsable versions allow. An older CLI's own push leaves the newer `cli_version` in place (its UPSERT sets hash and updated_at only). Why: on 2026-11-17 a canary.385 `spky` from PATH re-pushed pre-keyed ledger events to WhitePawn on 4.0.1 and pinned its DB at 300% CPU.
- **Internal indexes are only (re)defined when they changed, and then `CONCURRENTLY`.** `migrate::prune_unchanged_index_defines` drops a `DEFINE INDEX` whose live definition matches (an `OVERWRITE` rebuilds from scratch), and on server modes appends `CONCURRENTLY` to the rest: SurrealDB 4.0.1 makes a blocking build wait up to 60 s for every older write transaction (`WRITE_BARRIER_WAIT`), which held `spky migrate apply` past its 120 s HTTP timeout on a busy database. The apply then polls `INFO FOR INDEX` (`wait_for_index_builds`) and records the schema hash only once every build is `ready`: a failed build (UNIQUE over duplicates) fails the apply, one still running at `SPKY_INDEX_BUILD_TIMEOUT_SECS` (600) warns and leaves the hash unrecorded, and the prune treats an index whose build is in `error` as changed.
- **Generated event and function bodies must pass `query_lint`.** `cargo test -p sp00ky-cli sp00kys_own_schema_passes` lints everything sp00ky deploys. Inside a body, bind event values with `LET` first, write through `UPDATE / DELETE (SELECT VALUE id FROM t WHERE ...)`, never `INSIDE $list`, give every body lookup a single-column index (4.0.1 uses no composite index for a parameter in a body), keep a function's lookups and writes in helpers that call no other `fn::` (`fn::feature::put` and friends), and write select rules as `FULL`, not `WHERE true` (4.0.1 drops indexes for record users otherwise). A legacy-ledger lookup uses the correlated form `sp00ky::LEDGER_LOOKUP_ROWS`, the only shape 4.0.1 plans as an index read when a record user's write fires the event. Cost tests: `cargo test -p sp00ky-cli body_scan`.
- **Ledger accesses in generated events are key accesses.** `_00_version` rows are keyed by their record (`type::record('_00_version', [$after.id])`, see `docs/version-ledger.md`). Never add a `WHERE record_id = $after.id` (or any `UPDATE`/`DELETE ... WHERE` on a parameter) to an event body: SurrealDB 4.0.1 scans the table for it inside an event. `cargo test -p sp00ky-cli version_ledger` (plus `-- --include-ignored --test-threads=1` for the Docker 3.3.5/4.0.1 runs) fails if a write's cost grows with the ledger.
- **Don't commit the bin output.** The Rust binary is built per-platform and shipped via the npm tarball under `dist/`.

## Pointers

- Sync engine the generated client targets: `node_modules/@spooky-sync/core/AGENTS.md`
- Reactive UI bindings: `node_modules/@spooky-sync/client-solid/AGENTS.md`
- Live MCP introspection during dev: `node_modules/@spooky-sync/devtools-mcp/AGENTS.md`
