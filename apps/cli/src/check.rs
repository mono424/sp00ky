//! `spky check [--json]`: the one command an agent loops on after a change.
//!
//! Each check passes, fails or is skipped (it could not run here, e.g. no
//! Docker), and a failure carries a `hint` that says what to do and, where
//! there is one, the `file`/`line` it is about:
//!
//! 1. `config`: sp00ky.yml parses and validates.
//! 2. `schema`: the schema parses and builds into the server schema.
//! 3. `types`: generated client types match the schema. Stale TypeScript types
//!    are regenerated in place (that is the fix an agent would make anyway).
//! 4. `typecheck`: the app's `tsc --noEmit`, when the app has a tsconfig.
//! 5. `migrations`: the schema has no change that no migration records
//!    (needs Docker for the throwaway SurrealDB that normalizes both sides;
//!    `skip` without it).
//!
//! Exits non-zero when anything fails. `spky doctor` stays the broader,
//! filesystem-only health report; this is the build-like gate.
use anyhow::Result;
use regex::Regex;
use serde_json::{json, Value};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use crate::backend::{self, ClientFormat, Sp00kyConfig, DEFAULT_CONFIG_PATH};
use crate::package_manager;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Status {
    Pass,
    Fail,
    Skip,
}

impl Status {
    fn as_str(self) -> &'static str {
        match self {
            Self::Pass => "pass",
            Self::Fail => "fail",
            Self::Skip => "skip",
        }
    }
}

#[derive(Debug, Clone)]
pub struct CheckResult {
    pub name: &'static str,
    pub status: Status,
    pub message: String,
    pub hint: Option<String>,
    pub file: Option<String>,
    pub line: Option<u32>,
}

impl CheckResult {
    fn pass(name: &'static str, message: impl Into<String>) -> Self {
        Self {
            name,
            status: Status::Pass,
            message: message.into(),
            hint: None,
            file: None,
            line: None,
        }
    }
    fn skip(name: &'static str, message: impl Into<String>) -> Self {
        Self {
            status: Status::Skip,
            ..Self::pass(name, message)
        }
    }
    fn fail(name: &'static str, message: impl Into<String>, hint: impl Into<String>) -> Self {
        Self {
            status: Status::Fail,
            hint: Some(hint.into()),
            ..Self::pass(name, message)
        }
    }
    fn at(mut self, file: Option<String>, line: Option<u32>) -> Self {
        self.file = file;
        self.line = line;
        self
    }

    pub fn to_json(&self) -> Value {
        let mut obj = json!({
            "name": self.name,
            "status": self.status.as_str(),
            "message": self.message,
        });
        if let Some(h) = &self.hint {
            obj["hint"] = json!(h);
        }
        if let Some(f) = &self.file {
            obj["file"] = json!(f);
        }
        if let Some(l) = self.line {
            obj["line"] = json!(l);
        }
        obj
    }
}

/// The whole report as `spky check --json` prints it.
pub fn report_json(checks: &[CheckResult]) -> Value {
    json!({
        "ok": !checks.iter().any(|c| c.status == Status::Fail),
        "checks": checks.iter().map(CheckResult::to_json).collect::<Vec<_>>(),
    })
}

pub fn run(emit_json: bool, project_dir: &Path) -> Result<()> {
    let checks = collect(project_dir);
    let ok = !checks.iter().any(|c| c.status == Status::Fail);
    if emit_json {
        println!("{}", serde_json::to_string_pretty(&report_json(&checks))?);
    } else {
        print_human(&checks, ok);
    }
    if !ok {
        std::process::exit(1);
    }
    Ok(())
}

pub fn collect(project_dir: &Path) -> Vec<CheckResult> {
    let mut checks = Vec::new();

    // 1. Config. Nothing else can run without it.
    let config_path = project_dir.join(DEFAULT_CONFIG_PATH);
    let config = match check_config(&config_path) {
        Ok(cfg) => {
            checks.push(CheckResult::pass("config", "sp00ky.yml is valid"));
            cfg
        }
        Err(c) => {
            checks.push(c);
            return checks;
        }
    };

    // 2. Schema. Types and migrations are meaningless for a schema that does
    // not parse, so they are skipped rather than reported as extra failures.
    let schema = check_schema(&config, project_dir);
    let schema_ok = schema.status == Status::Pass;
    checks.push(schema);

    // 3. Generated types.
    if schema_ok {
        checks.push(check_types(&config, project_dir));
    } else {
        checks.push(CheckResult::skip("types", "skipped: the schema does not parse"));
    }

    // 4. App typecheck (after regeneration, so it sees current types).
    checks.push(check_typecheck(&config, project_dir));

    // 5. Migration drift.
    if schema_ok {
        checks.push(check_migrations(&config, project_dir));
    } else {
        checks.push(CheckResult::skip("migrations", "skipped: the schema does not parse"));
    }

    checks
}

fn check_config(config_path: &Path) -> std::result::Result<Sp00kyConfig, CheckResult> {
    let file = Some(DEFAULT_CONFIG_PATH.to_string());
    let content = fs::read_to_string(config_path).map_err(|e| {
        CheckResult::fail(
            "config",
            format!("cannot read {}: {}", config_path.display(), e),
            "run this from the project root (the directory with sp00ky.yml), or create one with `npx spky init <name>`",
        )
        .at(file.clone(), None)
    })?;
    let base_dir = config_path.parent().unwrap_or(Path::new("."));
    let cfg = backend::parse_config_with_includes(&content, base_dir).map_err(|e| {
        let msg = format!("{e:#}");
        let line = yaml_line(&msg);
        CheckResult::fail("config", msg, "fix sp00ky.yml at the reported line")
            .at(file.clone(), line)
    })?;
    cfg.validate().map_err(|e| {
        CheckResult::fail("config", format!("{e:#}"), "fix the reported entry in sp00ky.yml")
            .at(file.clone(), None)
    })?;
    Ok(cfg)
}

fn check_schema(cfg: &Sp00kyConfig, project_dir: &Path) -> CheckResult {
    let resolved = cfg.resolved_schema();
    let rel = resolved.schema.display().to_string();
    let path = project_dir.join(&resolved.schema);
    let content = match fs::read_to_string(&path) {
        Ok(c) => c,
        Err(e) => {
            return CheckResult::fail(
                "schema",
                format!("cannot read {}: {}", rel, e),
                "create the schema file, or point `schema:` in sp00ky.yml at it",
            )
            .at(Some(rel), None)
        }
    };

    let mut parser = crate::parser::SchemaParser::new();
    if let Err(e) = parser.parse_file(&content) {
        let msg = format!("{e:#}");
        let line = surql_line(&msg);
        return CheckResult::fail(
            "schema",
            msg,
            "fix the SurrealQL at the reported position (SurrealDB 2/3 syntax: DEFINE TABLE / FIELD / INDEX / ACCESS)",
        )
        .at(Some(rel), line);
    }

    // The full server-schema pipeline (annotations, CRDT expansion, sync
    // events): what `migrate create` and `deploy` build.
    let builder = builder_config(cfg, project_dir);
    if let Err(e) = crate::schema_builder::build_server_schema(&builder) {
        return CheckResult::fail(
            "schema",
            format!("{e:#}"),
            "fix the schema statement or annotation the error names",
        )
        .at(Some(rel), None);
    }

    let tables = parser.tables.keys().filter(|t| !t.starts_with("_00_")).count();
    CheckResult::pass("schema", format!("{rel} parses ({tables} table(s))")).at(Some(rel), None)
}

fn builder_config(cfg: &Sp00kyConfig, project_dir: &Path) -> crate::schema_builder::SchemaBuilderConfig {
    crate::schema_builder::SchemaBuilderConfig {
        input_path: project_dir.join(cfg.resolved_schema().schema),
        config_path: Some(project_dir.join(DEFAULT_CONFIG_PATH)),
        mode: cfg.mode.clone().unwrap_or_default(),
        endpoint: None,
        secret: None,
        include_functions: false,
    }
}

/// Regenerate TypeScript client types (the fix an agent would apply anyway)
/// and say whether they had been stale. A Dart output is only compared by
/// age: its generator needs the Dart SDK.
fn check_types(cfg: &Sp00kyConfig, project_dir: &Path) -> CheckResult {
    if cfg.client_types.is_empty() {
        return CheckResult::skip("types", "no clientTypes configured in sp00ky.yml");
    }
    let has_dart = cfg.client_types.iter().any(|c| c.format == ClientFormat::Dart);
    if has_dart {
        // Same freshness rule as `spky doctor`: output at least as new as
        // the newest .surql.
        let resolved = cfg.resolved_schema();
        let src = fs::metadata(project_dir.join(&resolved.schema)).and_then(|m| m.modified()).ok();
        for ct in &cfg.client_types {
            let out = project_dir.join(&ct.output);
            let out_t = fs::metadata(&out).and_then(|m| m.modified()).ok();
            match (out_t, src) {
                (None, _) => {
                    return CheckResult::fail(
                        "types",
                        format!("{} is missing", ct.output),
                        "npx spky generate",
                    )
                    .at(Some(ct.output.clone()), None)
                }
                (Some(o), Some(s)) if o < s => {
                    return CheckResult::fail(
                        "types",
                        format!("{} is older than the schema", ct.output),
                        "npx spky generate",
                    )
                    .at(Some(ct.output.clone()), None)
                }
                _ => {}
            }
        }
        return CheckResult::pass("types", "generated types are newer than the schema");
    }

    let outputs: Vec<(String, Option<String>)> = cfg
        .client_types
        .iter()
        .map(|ct| (ct.output.clone(), fs::read_to_string(project_dir.join(&ct.output)).ok()))
        .collect();
    let exe = std::env::current_exe().unwrap_or_else(|_| PathBuf::from("spky"));
    let out = Command::new(exe)
        .arg("generate")
        .current_dir(project_dir)
        .stdin(Stdio::null())
        .output();
    match out {
        Ok(o) if o.status.success() => {
            let changed: Vec<String> = outputs
                .into_iter()
                .filter(|(path, before)| {
                    fs::read_to_string(project_dir.join(path)).ok() != *before
                })
                .map(|(path, _)| path)
                .collect();
            if changed.is_empty() {
                CheckResult::pass("types", "generated types match the schema")
            } else {
                CheckResult::pass(
                    "types",
                    format!("{} was stale and has been regenerated", changed.join(", ")),
                )
                .at(changed.first().cloned(), None)
            }
        }
        Ok(o) => CheckResult::fail(
            "types",
            format!("`spky generate` failed: {}", tail(&o.stderr, &o.stdout, 12)),
            "fix the error above, then `npx spky generate`",
        ),
        Err(e) => CheckResult::fail(
            "types",
            format!("could not run `spky generate`: {e}"),
            "npx spky generate",
        ),
    }
}

fn check_typecheck(cfg: &Sp00kyConfig, project_dir: &Path) -> CheckResult {
    let Some(app_dir) = crate::agents::frontend_app_dir(cfg, project_dir) else {
        return CheckResult::skip("typecheck", "no frontend app in sp00ky.yml (and no apps/app)");
    };
    let app_path = project_dir.join(&app_dir);
    if !app_path.join("tsconfig.json").exists() {
        return CheckResult::skip("typecheck", format!("{app_dir} has no tsconfig.json"));
    }
    let pm = package_manager::for_project(project_dir);
    let Some(tsc) = find_bin(&app_path, project_dir, "tsc") else {
        return CheckResult::fail(
            "typecheck",
            "TypeScript is not installed (no node_modules/.bin/tsc)",
            format!("{} install", pm.cmd()),
        );
    };
    let out = Command::new(&tsc)
        .args(["--noEmit", "-p", "tsconfig.json"])
        .current_dir(&app_path)
        .stdin(Stdio::null())
        .output();
    match out {
        Ok(o) if o.status.success() => CheckResult::pass("typecheck", format!("{app_dir} typechecks")),
        Ok(o) => {
            let text = String::from_utf8_lossy(&o.stdout).to_string();
            let errors = parse_tsc_errors(&text);
            match errors.first() {
                Some(first) => {
                    let shown: Vec<String> = errors
                        .iter()
                        .take(3)
                        .map(|e| format!("{}/{}:{}: {}", app_dir, e.file, e.line, e.message))
                        .collect();
                    CheckResult::fail(
                        "typecheck",
                        format!(
                            "{} type error(s); {}{}",
                            errors.len(),
                            shown.join("; "),
                            if errors.len() > 3 { "; ..." } else { "" }
                        ),
                        format!(
                            "fix the type errors (`cd {app_dir} && {}` lists them all)",
                            pm.run_script("typecheck")
                        ),
                    )
                    .at(Some(format!("{}/{}", app_dir, first.file)), Some(first.line))
                }
                None => CheckResult::fail(
                    "typecheck",
                    format!("tsc failed: {}", tail(&o.stderr, &o.stdout, 12)),
                    format!("cd {app_dir} && {}", pm.run_script("typecheck")),
                ),
            }
        }
        Err(e) => CheckResult::fail(
            "typecheck",
            format!("could not run tsc: {e}"),
            format!("{} install", pm.cmd()),
        ),
    }
}

fn check_migrations(cfg: &Sp00kyConfig, project_dir: &Path) -> CheckResult {
    if !package_manager::docker_available() {
        return CheckResult::skip(
            "migrations",
            "Docker is not running; start it to check that every schema change is recorded in a migration",
        );
    }
    let resolved = cfg.resolved_schema();
    let migrations_dir = project_dir.join(&resolved.migrations);
    let new_sql = match crate::schema_builder::build_server_schema(&builder_config(cfg, project_dir)) {
        Ok(s) => s,
        Err(e) => {
            return CheckResult::fail("migrations", format!("{e:#}"), "fix the schema first")
        }
    };
    let diff = (|| -> Result<crate::schema_diff::SchemaDiff> {
        let _quiet = crate::ui::silenced();
        let (old, new) = crate::schema_extract::extract_old_and_new_schemas(&migrations_dir, &new_sql)?;
        Ok(crate::schema_diff::diff_schemas(&old, &new))
    })();
    match diff {
        Ok(d) if d.is_empty() => CheckResult::pass("migrations", "the migrations match the schema"),
        Ok(d) => {
            let mut names: Vec<String> = d.added.iter().map(|s| format!("+{}", first_line(s))).collect();
            names.extend(d.removed.iter().map(|s| format!("-{}", first_line(s))));
            names.extend(d.modified.iter().map(|(_, s)| format!("~{}", first_line(s))));
            let shown: Vec<String> = names.iter().take(3).cloned().collect();
            CheckResult::fail(
                "migrations",
                format!(
                    "the schema has {} change(s) no migration records: {}{}",
                    names.len(),
                    shown.join("; "),
                    if names.len() > 3 { "; ..." } else { "" }
                ),
                "npx spky migrate create <name>   # e.g. add_notes",
            )
            .at(Some(resolved.migrations.display().to_string()), None)
        }
        Err(e) => CheckResult::skip("migrations", format!("could not diff the migrations: {e:#}")),
    }
}

fn first_line(s: &str) -> String {
    let l = s.lines().next().unwrap_or("").trim();
    if l.len() > 80 {
        format!("{}...", &l[..l.char_indices().nth(77).map(|(i, _)| i).unwrap_or(l.len())])
    } else {
        l.to_string()
    }
}

/// The nearest `node_modules/.bin/<name>` from `start` up to `root`.
fn find_bin(start: &Path, root: &Path, name: &str) -> Option<PathBuf> {
    let root = root.canonicalize().unwrap_or_else(|_| root.to_path_buf());
    let start = start.canonicalize().unwrap_or_else(|_| start.to_path_buf());
    for d in start.ancestors() {
        let bin = d.join("node_modules/.bin").join(name);
        if bin.exists() {
            return Some(bin);
        }
        if d == root {
            break;
        }
    }
    None
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TscError {
    pub file: String,
    pub line: u32,
    pub message: String,
}

/// `src/App.tsx(12,5): error TS2322: Type ...` lines from `tsc --noEmit`.
pub fn parse_tsc_errors(output: &str) -> Vec<TscError> {
    let re = Regex::new(r"^(.+?)\((\d+),(\d+)\): error (TS\d+): (.*)$").expect("regex");
    output
        .lines()
        .filter_map(|l| {
            let c = re.captures(l.trim_end())?;
            Some(TscError {
                file: c[1].to_string(),
                line: c[2].parse().ok()?,
                message: format!("{} {}", &c[4], &c[5]),
            })
        })
        .collect()
}

/// The line of a SurrealQL parse error (`--> [3:12]`).
fn surql_line(msg: &str) -> Option<u32> {
    let re = Regex::new(r"\[(\d+):(\d+)\]").ok()?;
    re.captures(msg).and_then(|c| c[1].parse().ok())
}

/// The line of a serde_yaml error (`at line 7 column 3`).
fn yaml_line(msg: &str) -> Option<u32> {
    let re = Regex::new(r"line (\d+)").ok()?;
    re.captures(msg).and_then(|c| c[1].parse().ok())
}

fn tail(stderr: &[u8], stdout: &[u8], n: usize) -> String {
    let text = format!(
        "{}\n{}",
        String::from_utf8_lossy(stderr),
        String::from_utf8_lossy(stdout)
    );
    let lines: Vec<&str> = text.lines().filter(|l| !l.trim().is_empty()).collect();
    lines[lines.len().saturating_sub(n)..].join(" | ")
}

fn print_human(checks: &[CheckResult], ok: bool) {
    let color = std::io::IsTerminal::is_terminal(&std::io::stdout());
    let paint = |code: &str, s: &str| {
        if color {
            format!("\x1b[{code}m{s}\x1b[0m")
        } else {
            s.to_string()
        }
    };
    println!();
    for c in checks {
        let mark = match c.status {
            Status::Pass => paint("32", "\u{2713}"),
            Status::Fail => paint("31", "\u{2717}"),
            Status::Skip => paint("2", "-"),
        };
        println!("  {} {:<11} {}", mark, c.name, c.message);
        if let (Some(f), line) = (&c.file, c.line) {
            if c.status == Status::Fail {
                match line {
                    Some(l) => println!("      at {}:{}", f, l),
                    None => println!("      at {}", f),
                }
            }
        }
        if let Some(h) = &c.hint {
            println!("      fix: {}", h);
        }
    }
    println!();
    let fails = checks.iter().filter(|c| c.status == Status::Fail).count();
    if ok {
        println!("  {}", paint("32", "All checks passed."));
    } else {
        println!("  {}", paint("31", &format!("{fails} check(s) failed.")));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::create::{scaffold, CodegenFormat, SchemaTemplate, ScaffoldOptions, Template};
    use crate::package_manager::PackageManager;
    use tempfile::TempDir;

    #[test]
    fn tsc_errors_parse_into_file_line_and_message() {
        let out = "src/App.tsx(12,5): error TS2322: Type 'string' is not assignable to type 'number'.\n\
                   src/Notes.tsx(3,1): error TS2307: Cannot find module './x'.\n\
                   Found 2 errors.";
        let errs = parse_tsc_errors(out);
        assert_eq!(errs.len(), 2);
        assert_eq!(errs[0].file, "src/App.tsx");
        assert_eq!(errs[0].line, 12);
        assert!(errs[0].message.starts_with("TS2322 Type 'string'"));
        assert_eq!(errs[1].line, 3);
    }

    #[test]
    fn json_report_shape() {
        let checks = vec![
            CheckResult::pass("config", "ok"),
            CheckResult::fail("typecheck", "1 type error(s)", "fix it").at(Some("apps/app/src/App.tsx".into()), Some(4)),
            CheckResult::skip("migrations", "no docker"),
        ];
        let v = report_json(&checks);
        assert_eq!(v["ok"], false);
        let arr = v["checks"].as_array().unwrap();
        assert_eq!(arr.len(), 3);
        assert_eq!(arr[0]["status"], "pass");
        assert!(arr[0].get("hint").is_none() && arr[0].get("file").is_none());
        assert_eq!(arr[1]["status"], "fail");
        assert_eq!(arr[1]["hint"], "fix it");
        assert_eq!(arr[1]["file"], "apps/app/src/App.tsx");
        assert_eq!(arr[1]["line"], 4);
        assert_eq!(arr[2]["status"], "skip");
        assert_eq!(report_json(&checks[..1])["ok"], true);
        // A skip alone is not a failure.
        assert_eq!(report_json(&checks[2..])["ok"], true);
    }

    #[test]
    fn missing_config_fails_and_stops() {
        let tmp = TempDir::new().unwrap();
        let checks = collect(tmp.path());
        assert_eq!(checks.len(), 1);
        assert_eq!(checks[0].name, "config");
        assert_eq!(checks[0].status, Status::Fail);
        assert!(checks[0].hint.as_deref().unwrap().contains("spky init"));
    }

    #[test]
    fn a_broken_schema_fails_with_its_file_and_skips_what_depends_on_it() {
        let tmp = TempDir::new().unwrap();
        let root = tmp.path().join("p");
        scaffold(
            &root,
            &ScaffoldOptions {
                project_name: "p".into(),
                is_schema_only: false,
                template: Template::React,
                schema_template: SchemaTemplate::Minimal,
                codegen_format: CodegenFormat::TypeScript,
                pm: PackageManager::Npm,
            },
        )
        .unwrap();

        let cfg = backend::load_config(&root.join(DEFAULT_CONFIG_PATH));
        assert_eq!(check_schema(&cfg, &root).status, Status::Pass);

        fs::write(
            root.join("packages/schema/src/schema.surql"),
            "DEFINE TABLE ok SCHEMAFULL;\nDEFINE FIELD nope ON TABLE ok TYPE strng;\n",
        )
        .unwrap();
        let c = check_schema(&cfg, &root);
        assert_eq!(c.status, Status::Fail, "{c:?}");
        assert_eq!(c.file.as_deref(), Some("packages/schema/src/schema.surql"));
        assert!(c.hint.is_some());
    }

    #[test]
    fn typecheck_without_node_modules_says_to_install() {
        let tmp = TempDir::new().unwrap();
        let root = tmp.path().join("p");
        scaffold(
            &root,
            &ScaffoldOptions {
                project_name: "p".into(),
                is_schema_only: false,
                template: Template::Solid,
                schema_template: SchemaTemplate::Empty,
                codegen_format: CodegenFormat::TypeScript,
                pm: PackageManager::Pnpm,
            },
        )
        .unwrap();
        let cfg = backend::load_config(&root.join(DEFAULT_CONFIG_PATH));
        let c = check_typecheck(&cfg, &root);
        assert_eq!(c.status, Status::Fail);
        assert_eq!(c.hint.as_deref(), Some("pnpm install"));
    }
}
