//! `spky agents init`: generate a tailored AGENTS.md in the consumer's app
//! root, parameterized by their parsed schema. `spky init` writes the same
//! file when it scaffolds a project.
//!
//! The generated file is the first thing an AI coding agent reads when
//! dropped into a sp00ky-backed app: it describes the framework's mental
//! model, the project layout and commands (for the project's own package
//! manager and app framework), lists *this* app's tables (with CRDT/owner
//! annotations), and points at the per-package guides shipped under
//! `node_modules/`.
use anyhow::{bail, Context, Result};
use std::fs;
use std::path::{Path, PathBuf};

use crate::annotations;
use crate::backend::{self, ResolvedSchema, Sp00kyConfig, DEFAULT_CONFIG_PATH};
use crate::create::Template;
use crate::package_manager::{self, PackageManager};
use crate::parser::{FieldType, SchemaParser};

const PREFIX: &str = "[sp00ky agents]";

/// What AGENTS.md says about the app side of the project: which client
/// binding, which package manager, and whether there is an app at all.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentsContext {
    /// The app's framework; `None` for a schema-only project or one whose
    /// app this cannot tell.
    pub template: Option<Template>,
    pub pm: PackageManager,
    /// The frontend app's directory, relative to the project root.
    pub app_dir: Option<String>,
}

impl AgentsContext {
    /// Read the context from an existing project: the frontend's directory
    /// from sp00ky.yml (else `apps/app`), its framework from its package.json
    /// dependencies, the package manager from the lockfile.
    pub fn detect(project_dir: &Path, cfg: &Sp00kyConfig) -> Self {
        let app_dir = frontend_app_dir(cfg, project_dir);
        let template = app_dir
            .as_ref()
            .and_then(|d| fs::read_to_string(project_dir.join(d).join("package.json")).ok())
            .and_then(|pkg| {
                if pkg.contains("\"@spooky-sync/client-react\"") {
                    Some(Template::React)
                } else if pkg.contains("\"@spooky-sync/client-solid") {
                    Some(Template::Solid)
                } else {
                    None
                }
            });
        Self {
            template,
            pm: package_manager::for_project(project_dir),
            app_dir,
        }
    }
}

/// The frontend app's directory relative to the project root: the frontend's
/// `dev.workdir`, else its `deploy.context`, else `apps/app` when it exists.
pub fn frontend_app_dir(cfg: &Sp00kyConfig, project_dir: &Path) -> Option<String> {
    if let Some((_, fe)) = cfg.frontend() {
        if let Some(backend::BackendDevConfig::Typed(backend::BackendDevTypedConfig::Npm {
            workdir: Some(w),
            ..
        })) = &fe.dev
        {
            return Some(w.trim_start_matches("./").to_string());
        }
        if let Some(ctx) = fe.deploy.as_ref().and_then(|d| d.context.clone()) {
            return Some(ctx.trim_start_matches("./").to_string());
        }
    }
    project_dir
        .join("apps/app/package.json")
        .exists()
        .then(|| "apps/app".to_string())
}

pub fn init(force: bool, out: Option<&Path>, project_dir: &Path) -> Result<()> {
    let cfg = backend::load_config(&project_dir.join(DEFAULT_CONFIG_PATH));
    let ctx = AgentsContext::detect(project_dir, &cfg);
    let rendered = render_project(project_dir, &cfg, &ctx)?;

    let target = match out {
        Some(p) => p.to_path_buf(),
        None => project_dir.join("AGENTS.md"),
    };

    if target.exists() && !force {
        bail!(
            "{} {} already exists; re-run with --force to overwrite",
            PREFIX,
            target.display()
        );
    }

    if let Some(parent) = target.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent).ok();
        }
    }
    fs::write(&target, rendered).with_context(|| format!("writing {}", target.display()))?;

    eprintln!("{} wrote {}", PREFIX, target.display());
    Ok(())
}

/// Parse the project's schema and render its AGENTS.md.
pub fn render_project(project_dir: &Path, cfg: &Sp00kyConfig, ctx: &AgentsContext) -> Result<String> {
    let resolved = ResolvedSchema::from_config(&cfg.schema);
    let schema_path = project_dir.join(&resolved.schema);

    if !schema_path.exists() {
        bail!(
            "schema source not found at {}: run `spky init` to scaffold a project, or check the `schema:` entry in sp00ky.yml",
            schema_path.display()
        );
    }

    let content = fs::read_to_string(&schema_path)
        .with_context(|| format!("reading schema {}", schema_path.display()))?;

    let mut parser = SchemaParser::new();
    parser
        .parse_file(&content)
        .context("Failed to parse schema for AGENTS.md generation")?;

    // Merge field annotations (same pattern handle_generate uses)
    let field_annotations = annotations::extract_field_annotations(&content);
    for ((table, field), anns) in &field_annotations {
        if let Some(t) = parser.tables.get_mut(table) {
            if let Some(f) = t.fields.get_mut(field) {
                f.annotations = anns.clone();
            }
        }
    }

    Ok(render(&parser, &resolved, &cfg.client_types, ctx))
}

fn render(
    parser: &SchemaParser,
    resolved: &ResolvedSchema,
    client_types: &[backend::ClientTypeConfig],
    ctx: &AgentsContext,
) -> String {
    let mut s = String::new();
    let schema_file = path_str(&resolved.schema);
    let pm = ctx.pm;
    let (client_pkg, framework) = match ctx.template {
        Some(Template::React) => ("@spooky-sync/client-react", "React"),
        Some(Template::Solid) => ("@spooky-sync/client-solid", "SolidJS"),
        None => ("@spooky-sync/client-solid", "your UI framework"),
    };

    s.push_str("# AGENTS.md\n\n");
    s.push_str(
        "> Generated by `spky init` / `spky agents init`. Refresh it after schema changes: `npx spky agents init --force`.\n\n",
    );

    s.push_str("## What this app uses\n\n");
    s.push_str("**sp00ky**: a reactive, local-first SurrealDB sync framework. The schema in `");
    s.push_str(&schema_file);
    s.push_str("` is the source of truth (tables, fields, auth and permissions); `npx spky generate` turns it into the typed `schema.gen.ts` the app imports. Reads are live queries served from a local cache; writes are optimistic and sync to SurrealDB in the background.");
    if ctx.template.is_some() {
        s.push_str(&format!(" The app is {framework} + Vite + Tailwind, using `{client_pkg}`."));
    }
    s.push_str("\n\n");
    s.push_str("This is not Mastra/LangChain/LangGraph (not an agent runtime), and it is not Convex/PowerSync (different sync model: sp00ky uses SurrealDB live queries + a local DBSP circuit). There is no API server to write: the schema's PERMISSIONS are the access rules.\n\n");

    if let Some(app_dir) = &ctx.app_dir {
        s.push_str("## Project layout\n\n");
        s.push_str("```\n");
        s.push_str(&format!("{schema_file:<40} # schema: tables, fields, auth, PERMISSIONS\n"));
        for ct in client_types {
            s.push_str(&format!("{:<40} # GENERATED by `npx spky generate`, never edit\n", ct.output));
        }
        s.push_str(&format!("{:<40} # client config (`dbConfig`: endpoint, namespace, database)\n", format!("{app_dir}/src/db.ts")));
        s.push_str(&format!("{:<40} # app root component\n", format!("{app_dir}/src/App.tsx")));
        s.push_str(&format!("{:<40} # project config: schema path, apps, deploy\n", "sp00ky.yml"));
        s.push_str("```\n\n");
        if ctx.template.is_some() {
            s.push_str(&format!(
                "`{app_dir}/src/Notes.tsx` (when present) is a working live list plus optimistic create/delete: copy its pattern, then replace it with your own screens.\n\n"
            ));
        }
    }

    s.push_str("## Rules\n\n");
    s.push_str(&format!("1. **Schema first.** Model data in `{schema_file}` (SurrealQL, not SQL): tables, fields, `DEFINE ACCESS` for auth, and `PERMISSIONS` on every table. Then run `npx spky generate`. Never hand-edit `schema.gen.ts`.\n"));
    s.push_str("2. **Permissions are the backend.** The client talks to the database directly; a table's `PERMISSIONS` clause is the only thing that stops a user reading or writing someone else's rows. Write select rules as `FULL` or a real condition, never `WHERE true`.\n");
    s.push_str("3. **Read with live queries.** `useQuery(...)` re-renders when data changes on any device. Do not poll, and do not `fetch` your own data.\n");
    s.push_str("4. **Write with `db.create` / `db.update` / `db.delete`.** They are optimistic: the UI updates at once, the write syncs in the background. Ids are full `table:key` strings: `db.create('note:' + crypto.randomUUID().replace(/-/g, ''), {...})`.\n");
    s.push_str("5. **Owner fields are yours to set.** A `record<user>` owner field (often marked `-- @parent`) is not filled in for you: set it to the signed-in user's id in `db.create`, and check it in PERMISSIONS (`author = $auth.id`).\n");
    s.push_str("6. **No direct calls to external APIs from the client.** Use the outbox pattern: `npx spky api add` scaffolds a backend; the client writes a job row and the backend does the call.\n\n");

    s.push_str("## Commands\n\n");
    s.push_str("Run `spky` through `npx` (it is a project dependency, not on PATH), and pass `-y` to any command that might ask a question.\n\n");
    s.push_str("```bash\n");
    s.push_str(&format!("{:<34} # install dependencies\n", format!("{} install", pm.cmd())));
    s.push_str(&format!("{:<34} # regenerate types after a schema edit\n", "npx spky generate"));
    s.push_str(&format!("{:<34} # schema, types, typecheck, migrations: loop until ok\n", "npx spky check --json"));
    if ctx.app_dir.is_some() {
        s.push_str(&format!("{:<34} # local stack + app on http://localhost:3000 (needs Docker)\n", "npx spky dev"));
        s.push_str(&format!("{:<34} # generate types + production build of the app\n", pm.run_script("build")));
    }
    s.push_str(&format!("{:<34} # record a schema change as a migration (needs Docker)\n", "npx spky migrate create <name>"));
    s.push_str(&format!("{:<34} # deploy to Sp00ky Cloud\n", "npx spky deploy -y"));
    s.push_str("```\n\n");

    s.push_str("## Agent feedback loop\n\n");
    s.push_str("After any schema, config or app change:\n\n");
    s.push_str("```bash\n");
    s.push_str("npx spky check --json   # {\"ok\": bool, \"checks\": [{name, status, message, hint, file, line}]}\n");
    s.push_str("```\n\n");
    s.push_str("Fix every check with `\"status\": \"fail\"` (each carries a `hint`), and repeat until `\"ok\": true`. `skip` means the check could not run here (for example no Docker), not that it failed.\n\n");

    s.push_str("## Your tables\n\n");
    let user_tables: Vec<_> = parser
        .tables
        .iter()
        .filter(|(name, _)| !name.starts_with("_00_"))
        .collect();
    if user_tables.is_empty() {
        s.push_str("_(no tables yet: define your domain in `");
        s.push_str(&schema_file);
        s.push_str("`)_\n\n");
    } else {
        for (name, table) in &user_tables {
            s.push_str(&format!("### `{}`\n\n", name));

            let mut crdt_fields: Vec<(&String, String)> = Vec::new();
            let mut parent_fields: Vec<(&String, String)> = Vec::new();
            let mut record_links: Vec<(&String, String)> = Vec::new();

            for (field_name, field_def) in &table.fields {
                for ann in &field_def.annotations {
                    if ann.name == "crdt" {
                        crdt_fields.push((
                            field_name,
                            ann.value.clone().unwrap_or_else(|| "text".to_string()),
                        ));
                    } else if ann.name == "parent" {
                        if let Some(target) = record_target(&field_def.field_type) {
                            parent_fields.push((field_name, target));
                        }
                    }
                }
                // Plain record links (no @parent)
                if !field_def.annotations.iter().any(|a| a.name == "parent") {
                    if let Some(target) = record_target(&field_def.field_type) {
                        record_links.push((field_name, target));
                    }
                }
            }

            if !crdt_fields.is_empty() {
                s.push_str("**CRDT fields** (edit with `useCrdtField`; the field itself is the server-written plain text, readable in `useQuery` and filters; the client sets it only in the `db.create` that makes the record):\n");
                for (f, variant) in &crdt_fields {
                    s.push_str(&format!("- `{}.{}` (`@crdt {}`)\n", name, f, variant));
                }
                s.push('\n');
            }

            if !parent_fields.is_empty() {
                s.push_str("**Parent fields** (`@parent`; set it in the `db.create` that makes the record, and check it against `$auth.id` in PERMISSIONS):\n");
                for (f, target) in &parent_fields {
                    s.push_str(&format!("- `{}.{}` → `{}`\n", name, f, target));
                }
                s.push('\n');
            }

            if !record_links.is_empty() {
                s.push_str("**Record links:**\n");
                for (f, target) in &record_links {
                    s.push_str(&format!("- `{}.{}` → `{}`\n", name, f, target));
                }
                s.push('\n');
            }

            if crdt_fields.is_empty() && parent_fields.is_empty() && record_links.is_empty() {
                s.push_str("_(no CRDT, parent, or relationship annotations)_\n\n");
            }
        }
    }

    s.push_str("## Generated outputs\n\n");
    if client_types.is_empty() {
        s.push_str("_(no `clientTypes` configured in sp00ky.yml; add one to enable codegen)_\n\n");
    } else {
        for ct in client_types {
            s.push_str(&format!(
                "- `{}`: {}\n",
                ct.output,
                match ct.format {
                    backend::ClientFormat::Typescript => "TypeScript",
                    backend::ClientFormat::Dart => "Dart",
                }
            ));
        }
        s.push('\n');
    }

    s.push_str("## Where to look\n\n");
    s.push_str(&format!(
        "- `node_modules/{client_pkg}/AGENTS.md`: `useDb`, `useQuery`, `useCrdtField`, `Sp00kyProvider` for {framework}\n"
    ));
    s.push_str("- `node_modules/@spooky-sync/core/AGENTS.md`: sync engine, mutation queue, CRDT manager\n");
    s.push_str("- `node_modules/@spooky-sync/query-builder/AGENTS.md`: typed query DSL\n");
    s.push_str(
        "- `node_modules/@spooky-sync/cli/AGENTS.md`: `spky` subcommands and schema annotations\n",
    );
    s.push_str("- https://sp00ky.cloud/llms.txt: the docs, indexed for LLMs\n\n");

    s.push_str("## Common gotchas\n\n");
    s.push_str("1. **Run `npx spky generate` after every schema edit**, then `npx spky check --json`.\n");
    s.push_str("2. **Record IDs are full strings.** `db.create('thread:abc', {...})`, not `db.create('thread', {id: 'abc'})`.\n");
    s.push_str("3. **Queries need `.build()`** (or `.one().build()`). A bare `db.query('t')` is a builder and the hook never resolves.\n");
    match ctx.template {
        Some(Template::React) => {
            s.push_str("4. **React hooks return plain values.** `const q = useQuery(db.query('t').build())`, then `q.data`, `q.isLoading`, `q.isEmpty`. Pass `null` to skip a query. Use `key={String(row.id)}` in lists.\n");
            s.push_str("5. **Edit CRDT fields with `useCrdtField(table, id, field)`.** The column itself is the server-written plain text (it trails live edits). Set it only in the `db.create` that makes the record.\n");
        }
        _ => {
            s.push_str("4. **Solid hooks return accessors.** `const q = useQuery(() => db.query('t').build())`, then `q.data()`, `q.isLoading()`.\n");
            s.push_str("5. **Edit CRDT fields with `useCrdtField(table, () => id, field)`.** The column itself is the server-written plain text (it trails live edits). Set it only in the `db.create` that makes the record; bind editors to `useCrdtField(...)()?.getDoc()`.\n");
        }
    }
    s.push_str("6. **Stay on live queries.** `db.useRemote(fn)` / `remoteQuery` bypass the local cache and are not live: use them only for queries the builder cannot express.\n\n");

    if ctx.template == Some(Template::React) {
        s.push_str("## Patterns\n\n");
        s.push_str("`node_modules/@spooky-sync/client-react/skills/sp00ky-react/SKILL.md` walks through queries, mutations, auth, files and CRDT fields in React. (`npx spky recipe` snippets are written for SolidJS.)\n");
        return s;
    }

    s.push_str("## Cookbook recipes\n\n");
    s.push_str("Render a parameterized snippet for any of these:\n\n");
    s.push_str("- `npx spky recipe live-list --table <table>`: reactive list view\n");
    s.push_str("- `npx spky recipe optimistic-mutation --table <table>`: create-record form\n");
    s.push_str("- `npx spky recipe crdt-text-field --table <table> --field <field>`: collaborative textarea for a `@crdt text` field\n\n");
    s.push_str("Run `npx spky recipe list` for the full index, or read `node_modules/@spooky-sync/cli/templates/cookbook/INDEX.md`.\n");

    s
}

fn record_target(t: &FieldType) -> Option<String> {
    match t {
        FieldType::Record(target) => Some(target.clone()),
        FieldType::Option(inner) => record_target(inner),
        FieldType::Array(inner) => record_target(inner),
        _ => None,
    }
}

fn path_str(p: &PathBuf) -> String {
    p.display().to_string()
}
