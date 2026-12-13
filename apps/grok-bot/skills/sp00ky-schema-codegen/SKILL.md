---
name: sp00ky-schema-codegen
description: >-
  Use when editing SurrealDB schema, running spky generate/doctor, migrations,
  query allowlists, or CRDT and other schema annotations.
---

# Schema and codegen

Edit the `.surql` schema referenced by `sp00ky.yml`. Never hand-edit generated `schema.gen.ts` (or Dart) outputs as the long-term source.

## Loop

1. Edit schema annotations (`@crdt`, `@opaque`, `@nosync`) and relationships.
2. `spky generate` (alias `spky gen`) — refresh typed bindings.
3. `spky doctor --json` — fix anything red before more code.
4. Update app code against the new types.
5. If the app uses a query allowlist (`@spooky-sync/query-allowlist` / `q*` modules), regenerate it so remote queries stay permitted.

## Annotations that trip agents

- **@crdt text / @crdt prosemirror** (+ optional `@cursor`): field must be `TYPE string` with no VALUE/ASSERT. Generates `<table>__crdt_log` (and `__crdt_presence`); the column becomes server-written plain text. UI edits through `useCrdtField`, never `db.update`.
- **Owner fields** (`author`, `owner`): nothing fills them. Set them to the signed-in user's id in the create and check them in PERMISSIONS. `@parent` is retired: the CLI ignores it with a warning, so remove it.
- **Record links** — store full record ids (`user:…`, `thread:…`).

## Recipes

```bash
spky recipe list
spky recipe live-list --table <t>
spky recipe optimistic-mutation --table <t>
spky recipe crdt-text-field --table <t> --field <f>
```

Optionally `--out <path>`. (`spky scaffold` is a hidden alias that redirects to `recipe`.)

## AGENTS.md

In app repos: `spky agents init` (and `--force` after schema shape changes).
