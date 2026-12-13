//! `spky init`: scaffold a new sp00ky project.
//!
//! Two ways in, one scaffold:
//!
//! - A person at a terminal with no flags gets the guided flow: splash, then a
//!   question for each choice.
//! - Everyone else (`--agent`, `--yes`, no terminal on stdin or stdout, or a
//!   value given by flag) is never asked anything a flag already answered, and
//!   when unattended is never asked anything at all: every choice takes its
//!   default and a missing project name is an error naming the argument. An
//!   agent on a pseudo-terminal would otherwise render a menu and wait for a
//!   keypress it cannot send.
//!
//! [`resolve`] turns flags (plus answers, when someone is there to give them)
//! into an [`InitPlan`]; [`scaffold`] writes the tree without prompting or
//! shelling out; [`run`] does the rest (git, install, codegen, migration) and
//! prints next steps, as Markdown for an agent with `--agent`.
use anyhow::{bail, Context, Result};
use crossterm::{
    cursor::{Hide, MoveTo, Show},
    execute,
    style::{Attribute, Color, Print, ResetColor, SetAttribute, SetForegroundColor},
    terminal::{self, Clear, ClearType},
};
use inquire::Select;
use inquire::Text;
use std::fs;
use std::io::{self, IsTerminal, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, SystemTime};

use crate::doctor;
use crate::package_manager::{self, PackageManager};

// ---------------------------------------------------------------------------
// Version
// ---------------------------------------------------------------------------

/// Scaffolded projects pin `@spooky-sync/*` to the CLI's own version, so a
/// project created by a given CLI installs the matching packages.
const VERSION: &str = env!("CARGO_PKG_VERSION");

// ---------------------------------------------------------------------------
// Ghost art (matches AsciiGhost.tsx)
// ---------------------------------------------------------------------------

const RAW_GHOST: [&str; 12] = [
    "   \u{2584}\u{2584}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2584}\u{2584}   ",
    " \u{2584}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2584} ",
    " \u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588} ",
    " \u{2588}\u{2588}\u{2588}\u{2588}  \u{2588}\u{2588}\u{2588}\u{2588}  \u{2588}\u{2588}\u{2588}\u{2588} ",
    " \u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588} ",
    " \u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2580}  \u{2580}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588} ",
    " \u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}    \u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588} ",
    " \u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2584}  \u{2584}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588} ",
    " \u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588} ",
    " \u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588} ",
    " \u{2588}\u{2588}\u{2584} \u{2580}\u{2588}\u{2584}\u{2580} \u{2588}\u{2580} \u{2584}\u{2588}\u{2584}\u{2588} ",
    "  \u{2580}   \u{2588}   \u{2588}   \u{2580} \u{2580} ",
];

const EYES_CLOSED: &str = " \u{2588}\u{2588}\u{2588}\u{2588}\u{2580}\u{2580}\u{2588}\u{2588}\u{2588}\u{2588}\u{2580}\u{2580}\u{2588}\u{2588}\u{2588}\u{2588} ";


// ---------------------------------------------------------------------------
// Templates
// ---------------------------------------------------------------------------

mod templates {
    // Schema templates
    pub const SCHEMA_EMPTY: &str = include_str!("templates/schema/empty.surql");
    pub const SCHEMA_MINIMAL: &str = include_str!("templates/schema/minimal.surql");
    pub const SCHEMA_EXAMPLE: &str = include_str!("templates/schema/example.surql");

    // App files both frameworks share (only `apps/app` differs between them,
    // and only in the files below `solid` / `react`).
    pub const APP_TAILWIND_CONFIG: &str = include_str!("templates/app/common/tailwind.config.js.tmpl");
    pub const APP_POSTCSS_CONFIG: &str = include_str!("templates/app/common/postcss.config.js.tmpl");
    pub const APP_INDEX_HTML: &str = include_str!("templates/app/common/index.html.tmpl");
    pub const APP_GLOBAL_CSS: &str = include_str!("templates/app/common/src/global.css.tmpl");
    pub const APP_DB_TS: &str = include_str!("templates/app/common/src/db.ts.tmpl");
    pub const APP_VITE_ENV: &str = include_str!("templates/app/common/src/vite-env.d.ts.tmpl");
    pub const APP_SCHEMA_GEN: &str = include_str!("templates/app/common/src/schema.gen.ts.tmpl");

    /// The framework-specific files of `apps/app`.
    pub struct AppFiles {
        pub package_json: &'static str,
        pub vite_config: &'static str,
        pub tsconfig: &'static str,
        pub main_tsx: &'static str,
        pub app_tsx: &'static str,
        pub app_noauth_tsx: &'static str,
        pub auth_tsx: &'static str,
        pub notes_tsx: &'static str,
    }

    pub const SOLID: AppFiles = AppFiles {
        package_json: include_str!("templates/app/solid/package.json.tmpl"),
        vite_config: include_str!("templates/app/solid/vite.config.ts.tmpl"),
        tsconfig: include_str!("templates/app/solid/tsconfig.json.tmpl"),
        main_tsx: include_str!("templates/app/solid/src/main.tsx.tmpl"),
        app_tsx: include_str!("templates/app/solid/src/App.tsx.tmpl"),
        app_noauth_tsx: include_str!("templates/app/solid/src/App.noauth.tsx.tmpl"),
        auth_tsx: include_str!("templates/app/solid/src/auth.tsx.tmpl"),
        notes_tsx: include_str!("templates/app/solid/src/Notes.tsx.tmpl"),
    };

    pub const REACT: AppFiles = AppFiles {
        package_json: include_str!("templates/app/react/package.json.tmpl"),
        vite_config: include_str!("templates/app/react/vite.config.ts.tmpl"),
        tsconfig: include_str!("templates/app/react/tsconfig.json.tmpl"),
        main_tsx: include_str!("templates/app/react/src/main.tsx.tmpl"),
        app_tsx: include_str!("templates/app/react/src/App.tsx.tmpl"),
        app_noauth_tsx: include_str!("templates/app/react/src/App.noauth.tsx.tmpl"),
        auth_tsx: include_str!("templates/app/react/src/auth.tsx.tmpl"),
        notes_tsx: include_str!("templates/app/react/src/Notes.tsx.tmpl"),
    };

    // Shared templates
    pub const GITIGNORE: &str = include_str!("templates/shared/gitignore.tmpl");
    pub const ROOT_PACKAGE_JSON: &str = include_str!("templates/shared/root-package.json.tmpl");
    pub const PNPM_WORKSPACE: &str = include_str!("templates/shared/pnpm-workspace.yaml.tmpl");
    pub const SCHEMA_PACKAGE_JSON: &str = include_str!("templates/shared/schema-package.json.tmpl");
    pub const SP00KY_YML: &str = include_str!("templates/shared/sp00ky.yml.tmpl");

    // AI setup: CLAUDE.md imports the generated AGENTS.md.
    pub const CLAUDE_MD: &str = include_str!("templates/shared/claude-md.tmpl");
}

// ---------------------------------------------------------------------------
// Template rendering
// ---------------------------------------------------------------------------

fn render(template: &str, vars: &[(&str, &str)]) -> String {
    let mut result = template.to_string();
    for (key, value) in vars {
        let placeholder = format!("{{{{{}}}}}", key);
        result = result.replace(&placeholder, value);
    }
    result
}

// ---------------------------------------------------------------------------
// Splash screen animation
// ---------------------------------------------------------------------------

fn shift_line(line: &str, dir: f64) -> String {
    let trimmed = line.trim();
    if dir < -0.7 {
        format!("{}  ", trimmed) // Left
    } else if dir > 0.7 {
        format!("  {}", trimmed) // Right
    } else {
        format!(" {} ", trimmed) // Center
    }
}

fn show_splash() -> Result<()> {
    let mut stdout = io::stdout();

    // Skip animation if not a TTY
    if !stdout.is_terminal() {
        return Ok(());
    }

    let (term_width, term_height) = terminal::size().unwrap_or((80, 24));

    let title = "Sp00ky";
    let version_line = format!("v{}", VERSION);
    let intro_1 = "Real-time sync for SurrealDB.";
    let intro_2 = "Offline-first. Schema-driven. No backend code.";

    // Total block: 12 ghost + 1 blank + 1 title + 1 version + 1 blank + 2 intro + 1 blank + 1 separator = 20
    let block_height: u16 = 20;
    let start_y = if term_height > block_height + 2 {
        (term_height - block_height - 2) / 2
    } else {
        0
    };

    execute!(stdout, Hide, Clear(ClearType::All))?;

    let ghost_width = 20;
    let nanos_seed = || -> u64 {
        SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap_or_default()
            .subsec_nanos() as u64
    };

    let mut phase: f64 = 0.0;
    let mut blink = false;
    let mut blink_frames = 0u32;

    // Helper to center text
    let center_x = |text_len: usize| -> u16 {
        if (term_width as usize) > text_len {
            ((term_width as usize - text_len) / 2) as u16
        } else {
            0
        }
    };

    for _ in 0..25 {
        phase += 0.5;

        // Random blink: ~5% chance per frame
        if !blink && (nanos_seed() % 20 == 0) {
            blink = true;
            blink_frames = 2;
        }
        if blink {
            if blink_frames == 0 {
                blink = false;
            } else {
                blink_frames -= 1;
            }
        }

        let mut y = start_y;

        // Draw ghost
        for (i, row) in RAW_GHOST.iter().enumerate() {
            let wave_value = ((i as f64) * 0.6 + phase).sin();
            let content = if blink && i == 3 { EYES_CLOSED } else { row };
            let shifted = shift_line(content, wave_value);
            execute!(
                stdout,
                MoveTo(center_x(ghost_width), y),
                SetForegroundColor(Color::White),
                SetAttribute(Attribute::Bold),
                Print(&shifted),
                SetAttribute(Attribute::Reset),
            )?;
            y += 1;
        }

        y += 1; // blank

        // Title
        execute!(
            stdout,
            MoveTo(center_x(title.len()), y),
            SetForegroundColor(Color::White),
            SetAttribute(Attribute::Bold),
            Print(title),
            SetAttribute(Attribute::Reset),
        )?;
        y += 1;

        // Version
        execute!(
            stdout,
            MoveTo(center_x(version_line.len()), y),
            SetForegroundColor(Color::DarkGrey),
            Print(&version_line),
            ResetColor,
        )?;
        y += 2;

        // Intro lines
        execute!(
            stdout,
            MoveTo(center_x(intro_1.len()), y),
            SetForegroundColor(Color::White),
            Print(intro_1),
            ResetColor,
        )?;
        y += 1;

        execute!(
            stdout,
            MoveTo(center_x(intro_2.len()), y),
            SetForegroundColor(Color::White),
            Print(intro_2),
            ResetColor,
        )?;

        stdout.flush()?;
        thread::sleep(Duration::from_millis(100));
    }

    // After animation: move cursor below the content, show it, print separator
    let end_y = start_y + block_height - 1;

    // Draw a dim separator line
    let sep = "\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}";
    execute!(
        stdout,
        MoveTo(center_x(40), end_y),
        SetForegroundColor(Color::DarkGrey),
        Print(sep),
        ResetColor,
    )?;

    // Position cursor on the line after the separator for the prompt
    execute!(stdout, MoveTo(0, end_y + 2), Show)?;
    stdout.flush()?;

    Ok(())
}

// ---------------------------------------------------------------------------
// Choices
// ---------------------------------------------------------------------------

/// The framework of a full project's `apps/app`. Everything outside
/// `apps/app` (schema, sp00ky.yml, root files, agent files) is the same for
/// both.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum Template {
    Solid,
    React,
}

impl Template {
    pub fn label(self) -> &'static str {
        match self {
            Self::Solid => "SolidJS",
            Self::React => "React",
        }
    }
    pub fn flag(self) -> &'static str {
        match self {
            Self::Solid => "solid",
            Self::React => "react",
        }
    }
    fn client_pkg(self) -> &'static str {
        match self {
            Self::Solid => "@spooky-sync/client-solid",
            Self::React => "@spooky-sync/client-react",
        }
    }
    fn files(self) -> &'static templates::AppFiles {
        match self {
            Self::Solid => &templates::SOLID,
            Self::React => &templates::REACT,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum SchemaTemplate {
    Empty,
    Minimal,
    Example,
}

impl SchemaTemplate {
    fn label(self) -> &'static str {
        match self {
            Self::Empty => "Empty",
            Self::Minimal => "Minimal (User + Auth + Notes)",
            Self::Example => "Example (User + Threads + Comments)",
        }
    }
    pub fn flag(self) -> &'static str {
        match self {
            Self::Empty => "empty",
            Self::Minimal => "minimal",
            Self::Example => "example",
        }
    }
    fn has_auth(self) -> bool {
        !matches!(self, Self::Empty)
    }
    fn source(self) -> &'static str {
        match self {
            Self::Empty => templates::SCHEMA_EMPTY,
            Self::Minimal => templates::SCHEMA_MINIMAL,
            Self::Example => templates::SCHEMA_EXAMPLE,
        }
    }
    /// The table the starter screen lists and writes to, the field it shows,
    /// and the fields its create sets (`value` is the typed text, `me` the
    /// signed-in user's id). `None` for a schema without one.
    fn starter_list(self) -> Option<(&'static str, &'static str, &'static [&'static str])> {
        match self {
            Self::Empty => None,
            Self::Minimal => Some(("note", "text", &["text: value", "author: me"])),
            Self::Example => Some((
                "thread",
                "title",
                &["title: value", "content: value", "author: me"],
            )),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum ProjectKind {
    /// Schema + app (`apps/app`) + root workspace.
    Full,
    /// The schema package alone.
    Schema,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum CodegenFormat {
    #[value(name = "typescript", alias = "ts")]
    TypeScript,
    Dart,
    Skip,
}

impl CodegenFormat {
    fn label(self) -> &'static str {
        match self {
            Self::TypeScript => "TypeScript",
            Self::Dart => "Dart",
            Self::Skip => "Skip",
        }
    }
}

// ---------------------------------------------------------------------------
// Flags
// ---------------------------------------------------------------------------

/// `spky init [NAME] [flags]`. A value given by flag is never asked for.
#[derive(clap::Args, Debug, Clone, Default)]
pub struct InitArgs {
    /// Directory to create; also the project's name (lowercase letters,
    /// digits, `-`, `_`, `.`). `.` scaffolds into the current directory.
    /// Required with --agent, --yes or without a terminal.
    #[arg(value_name = "NAME")]
    pub name: Option<String>,
    /// App framework for apps/app [default: solid]
    #[arg(long, value_enum)]
    pub template: Option<Template>,
    /// Starter schema: minimal is user + auth + a notes table, example adds
    /// threads and comments [default: minimal]
    #[arg(long, value_enum)]
    pub schema: Option<SchemaTemplate>,
    /// full is schema + app; schema is the schema package alone [default: full]
    #[arg(long, value_enum)]
    pub kind: Option<ProjectKind>,
    /// Client types a schema-only project generates [default: typescript]
    #[arg(long, value_enum)]
    pub codegen: Option<CodegenFormat>,
    /// Package manager [default: the one that ran spky (npx, pnpm dlx,
    /// bunx), else npm]
    #[arg(long, value_enum)]
    pub pm: Option<PackageManager>,
    /// Do not create a git repository
    #[arg(long)]
    pub no_git: bool,
    /// Do not install dependencies
    #[arg(long)]
    pub no_install: bool,
    /// Run for an AI coding agent: never prompt, no splash or colour, progress
    /// on stderr, and Markdown next steps on stdout
    #[arg(long)]
    pub agent: bool,
}

impl InitArgs {
    /// True when any choice was made by flag.
    fn any_choice_given(&self) -> bool {
        self.name.is_some()
            || self.template.is_some()
            || self.schema.is_some()
            || self.kind.is_some()
            || self.codegen.is_some()
            || self.pm.is_some()
            || self.no_git
            || self.no_install
    }
}

/// Nobody can be asked: `--agent`, `--yes`, or no terminal on stdin or stdout.
/// Unattended, `spky init` takes every default and never prompts.
pub fn is_unattended(agent: bool, yes: bool, stdin_tty: bool, stdout_tty: bool) -> bool {
    agent || yes || !stdin_tty || !stdout_tty
}

/// Everything `spky init` will do, decided before anything is written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InitPlan {
    /// Where the project is written.
    pub dir: PathBuf,
    /// The npm-safe project name (`@<name>/app`).
    pub project_name: String,
    /// Scaffolding into an existing directory (`spky init .`).
    pub in_place: bool,
    pub kind: ProjectKind,
    pub template: Template,
    pub schema: SchemaTemplate,
    pub codegen: CodegenFormat,
    pub pm: PackageManager,
    pub git: bool,
    pub install: bool,
}

/// The questions a person at a terminal answers for the choices no flag
/// made. Tests stand in for the terminal.
pub trait Ask {
    fn name(&mut self) -> Result<String>;
    fn kind(&mut self) -> Result<ProjectKind>;
    fn template(&mut self) -> Result<Template>;
    fn schema(&mut self) -> Result<SchemaTemplate>;
    fn codegen(&mut self) -> Result<CodegenFormat>;
    fn pm(&mut self) -> PackageManager;
    fn git(&mut self) -> bool;
    fn install(&mut self, pm: PackageManager) -> bool;
}

/// The guided flow's questions, as `inquire` prompts.
struct TerminalAsk;

impl Ask for TerminalAsk {
    fn name(&mut self) -> Result<String> {
        Ok(Text::new("What is the name of your project?").prompt()?)
    }
    fn kind(&mut self) -> Result<ProjectKind> {
        let picked = Select::new(
            "What kind of project?",
            vec!["Full project (Schema + App)", "Schema only"],
        )
        .prompt()?;
        Ok(if picked == "Schema only" {
            ProjectKind::Schema
        } else {
            ProjectKind::Full
        })
    }
    fn template(&mut self) -> Result<Template> {
        let picked = Select::new("Which app framework?", vec!["SolidJS", "React"]).prompt()?;
        Ok(if picked == "React" {
            Template::React
        } else {
            Template::Solid
        })
    }
    fn schema(&mut self) -> Result<SchemaTemplate> {
        let options = [SchemaTemplate::Minimal, SchemaTemplate::Empty, SchemaTemplate::Example];
        let picked = Select::new(
            "Which schema template?",
            options.iter().map(|s| s.label()).collect(),
        )
        .prompt()?;
        Ok(options
            .into_iter()
            .find(|s| s.label() == picked)
            .unwrap_or(SchemaTemplate::Minimal))
    }
    fn codegen(&mut self) -> Result<CodegenFormat> {
        let options = [CodegenFormat::TypeScript, CodegenFormat::Dart, CodegenFormat::Skip];
        let picked = Select::new(
            "Which output format for code generation?",
            options.iter().map(|c| c.label()).collect(),
        )
        .prompt()?;
        Ok(options
            .into_iter()
            .find(|c| c.label() == picked)
            .unwrap_or(CodegenFormat::TypeScript))
    }
    fn pm(&mut self) -> PackageManager {
        package_manager::detect_preferred()
    }
    fn git(&mut self) -> bool {
        crate::ui::prefer("Initialize git repository?", true).unwrap_or(true)
    }
    fn install(&mut self, pm: PackageManager) -> bool {
        crate::ui::prefer(&format!("Install dependencies with {}?", pm.cmd()), true).unwrap_or(true)
    }
}

/// A project name npm accepts as a scope (`@<name>/app`): lowercase letters,
/// digits, `-`, `_` and `.`, starting with a letter or digit.
pub fn validate_project_name(name: &str) -> Result<()> {
    let ok_first = name
        .chars()
        .next()
        .is_some_and(|c| c.is_ascii_lowercase() || c.is_ascii_digit());
    let ok_rest = name
        .chars()
        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, '-' | '_' | '.'));
    if !ok_first || !ok_rest || name.len() > 100 {
        bail!(
            "invalid project name '{name}': use lowercase letters, digits, '-', '_' or '.', \
             starting with a letter or digit (e.g. my-app)"
        );
    }
    Ok(())
}

/// `name` made into a valid project name (for `spky init .`, from the
/// directory's name).
fn sanitize_project_name(name: &str) -> String {
    let mut out: String = name
        .to_ascii_lowercase()
        .chars()
        .map(|c| {
            if c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, '-' | '_' | '.') {
                c
            } else {
                '-'
            }
        })
        .collect();
    while out.starts_with(|c: char| !(c.is_ascii_lowercase() || c.is_ascii_digit())) {
        out.remove(0);
    }
    if out.is_empty() {
        "app".to_string()
    } else {
        out
    }
}

/// Decide every choice: a flag wins; otherwise `ask` (a person at a terminal)
/// is asked; with no one to ask, the default is taken, and a missing NAME is an
/// error naming the argument. `default_pm` is the unattended package manager
/// (the launcher's, else npm).
pub fn resolve(
    args: &InitArgs,
    mut ask: Option<&mut dyn Ask>,
    default_pm: PackageManager,
    cwd: &Path,
) -> Result<InitPlan> {
    if args.kind == Some(ProjectKind::Schema) && args.template.is_some() {
        bail!("--template applies to full projects; drop it, or use --kind full");
    }

    let name = match (&args.name, ask.as_deref_mut()) {
        (Some(n), _) => n.trim().to_string(),
        (None, Some(a)) => a.name()?.trim().to_string(),
        (None, None) => bail!(
            "missing project name: pass it as the first argument, e.g. `spky init my-app --agent` \
             (`spky init .` scaffolds into the current directory)"
        ),
    };
    let (dir, project_name, in_place) = if name == "." {
        let base = cwd
            .file_name()
            .map(|n| n.to_string_lossy().to_string())
            .unwrap_or_default();
        (cwd.to_path_buf(), sanitize_project_name(&base), true)
    } else {
        validate_project_name(&name)?;
        (cwd.join(&name), name.clone(), false)
    };

    let kind = match (args.kind, ask.as_deref_mut()) {
        (Some(k), _) => k,
        (None, Some(a)) if args.template.is_none() => a.kind()?,
        _ => ProjectKind::Full,
    };
    if kind == ProjectKind::Full
        && matches!(args.codegen, Some(CodegenFormat::Dart | CodegenFormat::Skip))
    {
        bail!("--codegen applies to --kind schema; a full project always generates TypeScript for apps/app");
    }

    let template = match (args.template, kind, ask.as_deref_mut()) {
        (Some(t), _, _) => t,
        (None, ProjectKind::Full, Some(a)) => a.template()?,
        _ => Template::Solid,
    };
    let schema = match (args.schema, ask.as_deref_mut()) {
        (Some(s), _) => s,
        (None, Some(a)) => a.schema()?,
        (None, None) => SchemaTemplate::Minimal,
    };
    let codegen = match (args.codegen, kind, ask.as_deref_mut()) {
        (_, ProjectKind::Full, _) => CodegenFormat::TypeScript,
        (Some(c), _, _) => c,
        (None, ProjectKind::Schema, Some(a)) => a.codegen()?,
        (None, ProjectKind::Schema, None) => CodegenFormat::TypeScript,
    };
    let pm = match (args.pm, ask.as_deref_mut()) {
        (Some(p), _) => p,
        (None, Some(a)) => a.pm(),
        (None, None) => default_pm,
    };
    let git = match (args.no_git, ask.as_deref_mut()) {
        (true, _) => false,
        (false, Some(a)) => a.git(),
        (false, None) => true,
    };
    let install = match (args.no_install, ask.as_deref_mut()) {
        (true, _) => false,
        (false, Some(a)) => a.install(pm),
        (false, None) => true,
    };

    Ok(InitPlan {
        dir,
        project_name,
        in_place,
        kind,
        template,
        schema,
        codegen,
        pm,
        git,
        install,
    })
}

// ---------------------------------------------------------------------------
// Scaffold: pure file writing, no prompts, no shell-outs (tests call it)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct ScaffoldOptions {
    pub project_name: String,
    pub is_schema_only: bool,
    pub template: Template,
    pub schema_template: SchemaTemplate,
    pub codegen_format: CodegenFormat,
    pub pm: PackageManager,
}

impl ScaffoldOptions {
    fn from_plan(plan: &InitPlan) -> Self {
        Self {
            project_name: plan.project_name.clone(),
            is_schema_only: plan.kind == ProjectKind::Schema,
            template: plan.template,
            schema_template: plan.schema,
            codegen_format: plan.codegen,
            pm: plan.pm,
        }
    }
}

/// The `apps:` block of a full project's sp00ky.yml: the app `spky dev` runs
/// (its `dev` script, through the project's package manager) and `spky
/// deploy` builds and hosts as a static site, with the deployed database's
/// endpoint in `VITE_DB_ENDPOINT` / `VITE_DB_NS` / `VITE_DB_DB`.
fn apps_section(pm: PackageManager) -> String {
    format!(
        "\n\n# The app. `spky dev` runs its dev server; `spky deploy` builds it with the\n\
         # deployed database in VITE_DB_ENDPOINT / VITE_DB_NS / VITE_DB_DB and hosts\n\
         # the static output.\n\
         apps:\n  web:\n    type: frontend\n    dev:\n      type: npm\n      script: dev\n      \
         workdir: apps/app\n      port: 3000\n    deploy:\n      context: apps/app\n      \
         static:\n        build: {} run build\n        dir: dist",
        pm.cmd()
    )
}

/// Write the project tree to `root_path`. Pure file-writing: no prompts,
/// no shell-out. Callable from tests.
pub fn scaffold(root_path: &Path, opts: &ScaffoldOptions) -> Result<()> {
    let ScaffoldOptions {
        project_name,
        is_schema_only,
        template,
        schema_template,
        codegen_format,
        pm,
    } = opts.clone();

    fs::create_dir_all(root_path)?;

    let schema_path = if is_schema_only {
        root_path.to_path_buf()
    } else {
        root_path.join("packages/schema")
    };

    write_schema_package(
        &schema_path,
        &project_name,
        schema_template,
        codegen_format,
        is_schema_only,
    )?;

    write_file(root_path.join(".gitignore"), templates::GITIGNORE)?;

    if !is_schema_only {
        let client_types_section = match codegen_format {
            CodegenFormat::Skip => String::new(),
            CodegenFormat::TypeScript => {
                "\nclientTypes:\n  - format: typescript\n    output: apps/app/src/schema.gen.ts"
                    .to_string()
            }
            CodegenFormat::Dart => {
                "\nclientTypes:\n  - format: dart\n    output: apps/app/src/schema.gen.dart"
                    .to_string()
            }
        };
        write_file(
            root_path.join("sp00ky.yml"),
            &render(
                templates::SP00KY_YML,
                &[
                    ("SCHEMA_DIR", "packages/schema"),
                    ("CLIENT_TYPES_SECTION", &client_types_section),
                    ("APPS_SECTION", &apps_section(pm)),
                ],
            ),
        )?;

        if pm == PackageManager::Pnpm {
            write_file(
                root_path.join("pnpm-workspace.yaml"),
                templates::PNPM_WORKSPACE,
            )?;
        }

        let app_pkg = format!("@{}/app", project_name);
        let app_dev_cmd = pm.run_filter(&app_pkg, "dev");
        let app_build_cmd = pm.run_filter(&app_pkg, "build");
        let workspaces_block = workspaces_block(pm);
        let overrides_block = overrides_block(pm, VERSION);

        write_file(
            root_path.join("package.json"),
            &render(
                templates::ROOT_PACKAGE_JSON,
                &[
                    ("PROJECT_NAME", &project_name),
                    ("VERSION", VERSION),
                    ("APP_DEV_CMD", &app_dev_cmd),
                    ("APP_BUILD_CMD", &app_build_cmd),
                    ("WORKSPACES_BLOCK", &workspaces_block),
                    ("OVERRIDES_BLOCK", &overrides_block),
                ],
            ),
        )?;

        write_app_package(root_path, &project_name, template, schema_template)?;
    }

    // Agent files: AGENTS.md is generated from the schema just written (the
    // same file `spky agents init` writes); CLAUDE.md imports it.
    let cfg = crate::backend::load_config(&root_path.join(crate::backend::DEFAULT_CONFIG_PATH));
    let ctx = crate::agents::AgentsContext {
        template: (!is_schema_only).then_some(template),
        pm,
        app_dir: (!is_schema_only).then(|| "apps/app".to_string()),
    };
    let agents_md = crate::agents::render_project(root_path, &cfg, &ctx)?;
    write_file(root_path.join("AGENTS.md"), &agents_md)?;
    write_file(root_path.join("CLAUDE.md"), templates::CLAUDE_MD)?;

    Ok(())
}

// ---------------------------------------------------------------------------
// Package-manager-aware JSON fragments for the root package.json template.
// Each fragment is leading-comma so the template stays valid JSON.
// ---------------------------------------------------------------------------

fn workspaces_block(pm: PackageManager) -> String {
    match pm {
        // pnpm uses pnpm-workspace.yaml; nothing to inject here.
        PackageManager::Pnpm => String::new(),
        PackageManager::Npm | PackageManager::Bun => {
            ",\n  \"workspaces\": [\"apps/*\", \"packages/*\"]".to_string()
        }
    }
}

fn overrides_block(pm: PackageManager, version: &str) -> String {
    let entries = format!(
        "\"@spooky-sync/query-builder\": \"{v}\",\n      \"@spooky-sync/core\": \"{v}\",\n      \"@spooky-sync/ssp-wasm\": \"{v}\"",
        v = version
    );
    match pm {
        PackageManager::Pnpm => format!(
            ",\n  \"pnpm\": {{\n    \"overrides\": {{\n      {}\n    }}\n  }}",
            entries
        ),
        // npm overrides aren't transitive the way pnpm.overrides are, but the
        // top-level `overrides` field is the closest equivalent and pins our
        // own packages consistently across direct deps. Bun reads the same field.
        PackageManager::Npm | PackageManager::Bun => format!(
            ",\n  \"overrides\": {{\n    {}\n  }}",
            entries.replace("\n      ", "\n    ")
        ),
    }
}

// ---------------------------------------------------------------------------
// Schema package creation
// ---------------------------------------------------------------------------

fn write_schema_package(
    schema_path: &Path,
    project_name: &str,
    schema_template: SchemaTemplate,
    codegen_format: CodegenFormat,
    is_schema_only: bool,
) -> Result<()> {
    fs::create_dir_all(schema_path.join("src/buckets"))?;
    fs::create_dir_all(schema_path.join("src/outbox"))?;
    fs::create_dir_all(schema_path.join("migrations"))?;
    fs::create_dir_all(schema_path.join(".sp00ky"))?;

    write_file(schema_path.join("src/schema.surql"), schema_template.source())?;

    // Package name
    let pkg_name = if is_schema_only {
        project_name.to_string()
    } else {
        format!("@{}/schema", project_name)
    };

    // Scripts for schema package
    let scripts = if is_schema_only {
        // Schema-only: all scripts live here
        let mut s = String::from(
            "\n    \"dev\": \"spky dev\",\n    \"check\": \"spky check\",\n    \"migrate:create\": \"spky migrate create\",\n    \"migrate:apply\": \"spky migrate apply --url http://localhost:8666\",\n    \"migrate:status\": \"spky migrate status --url http://localhost:8666\""
        );
        if codegen_format != CodegenFormat::Skip {
            s.push_str(",\n    \"build\": \"spky generate\"");
        }
        s
    } else {
        // Full project: no sp00ky scripts in schema package (they live at root)
        String::new()
    };

    // devDependencies for schema package
    let dev_dependencies = if is_schema_only {
        // Schema-only: CLI dep lives here
        format!(
            ",\n  \"devDependencies\": {{\n    \"@spooky-sync/cli\": \"{}\"\n  }}",
            VERSION
        )
    } else {
        // Full project: CLI dep is at root
        String::new()
    };

    write_file(
        schema_path.join("package.json"),
        &render(
            templates::SCHEMA_PACKAGE_JSON,
            &[
                ("PACKAGE_NAME", &pkg_name),
                ("SCRIPTS", &scripts),
                ("DEV_DEPENDENCIES", &dev_dependencies),
            ],
        ),
    )?;

    // sp00ky.yml: only for schema-only projects (full projects write it at root)
    if is_schema_only {
        let client_types_section = match codegen_format {
            CodegenFormat::Skip => String::new(),
            CodegenFormat::TypeScript => {
                "\nclientTypes:\n  - format: typescript\n    output: ./schema.gen.ts".to_string()
            }
            CodegenFormat::Dart => {
                "\nclientTypes:\n  - format: dart\n    output: ./schema.gen.dart".to_string()
            }
        };

        write_file(
            schema_path.join("sp00ky.yml"),
            &render(
                templates::SP00KY_YML,
                &[
                    ("SCHEMA_DIR", "."),
                    ("CLIENT_TYPES_SECTION", &client_types_section),
                    ("APPS_SECTION", ""),
                ],
            ),
        )?;
    }

    if !is_schema_only {
        write_file(schema_path.join(".gitignore"), templates::GITIGNORE)?;
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// App package creation (apps/app: the only part that differs by framework)
// ---------------------------------------------------------------------------

fn write_app_package(
    root_path: &Path,
    project_name: &str,
    template: Template,
    schema_template: SchemaTemplate,
) -> Result<()> {
    let app_path = root_path.join("apps/app");
    fs::create_dir_all(app_path.join("src"))?;
    let files = template.files();

    let (list_table, list_field, create_fields) = schema_template
        .starter_list()
        .map(|(t, f, c)| (t, f, c.join(",\n      ") + ","))
        .unwrap_or(("", "", String::new()));
    let vars: &[(&str, &str)] = &[
        ("PROJECT_NAME", project_name),
        ("VERSION", VERSION),
        ("CLIENT_PKG", template.client_pkg()),
        ("LIST_TABLE", list_table),
        ("LIST_FIELD", list_field),
        ("CREATE_FIELDS", &create_fields),
    ];

    // Shared files
    write_file(
        app_path.join("tailwind.config.js"),
        templates::APP_TAILWIND_CONFIG,
    )?;
    write_file(
        app_path.join("postcss.config.js"),
        templates::APP_POSTCSS_CONFIG,
    )?;
    write_file(
        app_path.join("index.html"),
        &render(templates::APP_INDEX_HTML, vars),
    )?;
    write_file(app_path.join("src/global.css"), templates::APP_GLOBAL_CSS)?;
    write_file(app_path.join("src/db.ts"), &render(templates::APP_DB_TS, vars))?;
    write_file(app_path.join("src/vite-env.d.ts"), templates::APP_VITE_ENV)?;
    write_file(
        app_path.join("src/schema.gen.ts"),
        templates::APP_SCHEMA_GEN,
    )?;

    // Framework files
    write_file(
        app_path.join("package.json"),
        &render(files.package_json, vars),
    )?;
    write_file(app_path.join("vite.config.ts"), files.vite_config)?;
    write_file(app_path.join("tsconfig.json"), files.tsconfig)?;
    write_file(app_path.join("src/main.tsx"), files.main_tsx)?;

    // Auth-conditional files: sign-in plus the starter live list when the
    // schema has users, a plain welcome screen when it is empty.
    if schema_template.has_auth() {
        write_file(app_path.join("src/App.tsx"), &render(files.app_tsx, vars))?;
        write_file(app_path.join("src/auth.tsx"), files.auth_tsx)?;
        write_file(app_path.join("src/Notes.tsx"), &render(files.notes_tsx, vars))?;
    } else {
        write_file(
            app_path.join("src/App.tsx"),
            &render(files.app_noauth_tsx, vars),
        )?;
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn write_file<P: AsRef<Path>>(path: P, content: &str) -> Result<()> {
    if let Some(parent) = path.as_ref().parent() {
        if !parent.exists() {
            fs::create_dir_all(parent)
                .with_context(|| format!("Failed to create directory {:?}", parent))?;
        }
    }
    fs::write(&path, content)
        .with_context(|| format!("Failed to write file {:?}", path.as_ref()))?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Output
// ---------------------------------------------------------------------------

/// How `spky init` talks. A person at a terminal gets colour and the child
/// processes' own output; otherwise there is no ANSI, child output is kept
/// unless a step fails, and with `--agent` progress goes to stderr so stdout
/// carries only the Markdown next steps.
struct Out {
    color: bool,
    agent: bool,
}

impl Out {
    fn line(&self, s: &str) {
        if self.agent {
            eprintln!("{s}");
        } else {
            println!("{s}");
        }
    }
    fn ok(&self, s: &str) {
        if self.color {
            self.line(&format!("  \x1b[32m\u{2713}\x1b[0m {s}"));
        } else {
            self.line(&format!("  \u{2713} {s}"));
        }
    }
    fn warn(&self, s: &str) {
        if self.color {
            self.line(&format!("  \x1b[33m!\x1b[0m {s}"));
        } else {
            self.line(&format!("  ! {s}"));
        }
    }
    fn step(&self, s: &str) {
        self.line(&format!("  {s}"));
    }
    /// Run `cmd`. With colour, its output streams through; otherwise it is
    /// kept and its tail printed (to stderr) only when it fails.
    fn run(&self, cmd: &mut Command) -> bool {
        if self.color {
            return cmd.status().map(|s| s.success()).unwrap_or(false);
        }
        match cmd.stdin(Stdio::null()).output() {
            Ok(o) if o.status.success() => true,
            Ok(o) => {
                let text = format!(
                    "{}{}",
                    String::from_utf8_lossy(&o.stdout),
                    String::from_utf8_lossy(&o.stderr)
                );
                let lines: Vec<&str> = text.lines().collect();
                for l in &lines[lines.len().saturating_sub(30)..] {
                    eprintln!("    {l}");
                }
                false
            }
            Err(e) => {
                eprintln!("    {e}");
                false
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Public entry point
// ---------------------------------------------------------------------------

/// What the post-scaffold steps achieved, for the next-steps text.
#[derive(Debug, Default)]
struct Outcome {
    generated: bool,
    installed: bool,
    migration: Option<bool>,
    git: bool,
    docker: bool,
}

pub fn run(args: InitArgs) -> Result<()> {
    let stdin_tty = io::stdin().is_terminal();
    let stdout_tty = io::stdout().is_terminal();
    let unattended = is_unattended(args.agent, crate::ui::assume_yes(), stdin_tty, stdout_tty);
    let out = Out {
        color: !unattended && !args.agent,
        agent: args.agent,
    };

    // The splash belongs to the guided flow: a person, at a terminal, who has
    // not answered anything by flag yet.
    if !unattended && !args.any_choice_given() {
        show_splash()?;
    }

    let cwd = std::env::current_dir().context("Failed to read the current directory")?;
    let mut terminal = TerminalAsk;
    let ask: Option<&mut dyn Ask> = if unattended { None } else { Some(&mut terminal) };
    let plan = resolve(&args, ask, package_manager::detect_unattended(), &cwd)?;
    let is_schema_only = plan.kind == ProjectKind::Schema;

    prepare_dir(&plan, unattended)?;

    out.line("");
    out.step(&format!(
        "Creating {} project {} ({}{} schema, {})...",
        if is_schema_only { "schema-only" } else { "full" },
        plan.project_name,
        if is_schema_only {
            String::new()
        } else {
            format!("{}, ", plan.template.label())
        },
        plan.schema.flag(),
        plan.pm.cmd(),
    ));
    scaffold(&plan.dir, &ScaffoldOptions::from_plan(&plan))?;
    out.ok(&format!("Project {} created at {}", plan.project_name, plan.dir.display()));

    let mut outcome = Outcome {
        docker: package_manager::docker_available(),
        ..Default::default()
    };
    // Use the current binary directly instead of the npm-installed one, so we
    // always get the same config-loading behavior as this init.
    let current_exe = std::env::current_exe().unwrap_or_else(|_| PathBuf::from("spky"));

    // Types first: generation needs no node_modules, so even `--no-install`
    // leaves a project whose app typechecks once installed.
    if plan.codegen != CodegenFormat::Skip && plan.codegen != CodegenFormat::Dart {
        out.step("Generating schema types...");
        outcome.generated = out.run(
            Command::new(&current_exe)
                .args(["generate"])
                .current_dir(&plan.dir),
        );
        if outcome.generated {
            out.ok("Schema types generated");
        } else {
            out.warn("Could not generate schema types (run `npx spky generate`)");
        }
    }

    if plan.install {
        let pm_cmd = plan.pm.cmd();
        if !package_manager::is_on_path(pm_cmd) {
            out.warn(&format!("{pm_cmd} is not on PATH. Skipping install."));
        } else {
            out.step(&format!("Installing dependencies with {pm_cmd}..."));
            outcome.installed = out.run(
                Command::new(pm_cmd)
                    .args(["install"])
                    .current_dir(&plan.dir),
            );
            if outcome.installed {
                out.ok("Dependencies installed");
            } else {
                out.warn(&format!("Could not install dependencies with {pm_cmd}"));
            }
        }
    }

    // The initial migration diffs the schema in a throwaway SurrealDB, which
    // needs Docker. Without it, say so and move on.
    if !is_schema_only {
        if outcome.docker {
            out.step("Creating initial migration...");
            let ok = out.run(
                Command::new(&current_exe)
                    .args(["migrate", "create", "initial"])
                    .current_dir(&plan.dir),
            );
            outcome.migration = Some(ok);
            if ok {
                out.ok("Initial migration created");
            } else {
                out.warn("Could not create the initial migration");
            }
        } else {
            out.warn("Docker is not running: skipped the initial migration (`npx spky migrate create initial` once it runs)");
        }
    }

    // Git last, so the first commit holds the generated types and the lockfile.
    if plan.git {
        outcome.git = init_git(&plan.dir, &out);
    }

    // Diagnostics for a person; an agent gets `spky check` in its next steps.
    if !args.agent && !is_schema_only && outcome.installed && !unattended {
        println!("\n  Running diagnostics...");
        let _ = doctor::run(false, &plan.dir, /*treat_warn_as_ok=*/ true);
    }

    if args.agent {
        // Start the Sp00ky Cloud sign-in now, so the person signs in while the
        // agent builds and the first deploy does not stop for it. Not in CI,
        // where nobody opens the link.
        let sign_in = (!is_schema_only && std::env::var_os("CI").is_none())
            .then(crate::cloud::start_sign_in);
        print!("{}", agent_next_steps(&plan, &outcome, sign_in.as_ref()));
        io::stdout().flush().ok();
    } else {
        print_next_steps(&plan, &outcome, &out);
    }
    Ok(())
}

/// Refuse to write over anything. An existing directory is reused only when
/// empty (or, for `init .`, when it holds no project yet); a person at a
/// terminal may agree to replace a non-empty one, but `--yes` never does:
/// deleting a directory is not something to agree to by reflex.
fn prepare_dir(plan: &InitPlan, unattended: bool) -> Result<()> {
    let dir = &plan.dir;
    if plan.in_place {
        for f in ["sp00ky.yml", "package.json", "apps", "packages"] {
            if dir.join(f).exists() {
                bail!(
                    "{} already holds a project ({} exists). Run `spky init <name>` to create a new directory.",
                    dir.display(),
                    f
                );
            }
        }
        return Ok(());
    }
    if !dir.exists() {
        return Ok(());
    }
    let empty = fs::read_dir(dir).map(|mut d| d.next().is_none()).unwrap_or(false);
    if empty {
        return Ok(());
    }
    if unattended {
        bail!(
            "{} already exists and is not empty. Pick another name, or remove it first.",
            dir.display()
        );
    }
    if !crate::ui::consent("Directory already exists. Overwrite?")? {
        bail!("Aborted: {} already exists.", dir.display());
    }
    fs::remove_dir_all(dir)?;
    Ok(())
}

fn init_git(dir: &Path, out: &Out) -> bool {
    let quiet = |args: &[&str]| {
        Command::new("git")
            .args(args)
            .current_dir(dir)
            .stdin(Stdio::null())
            .output()
            .map(|o| o.status.success())
            .unwrap_or(false)
    };
    if dir.join(".git").exists() {
        return true;
    }
    if !quiet(&["init", "-q"]) {
        out.warn("Could not initialize git (is git installed?)");
        return false;
    }
    quiet(&["add", "-A"]);
    // Best effort: a machine with no git identity still gets the repository.
    let committed = quiet(&["commit", "-q", "-m", "Initial commit from spky init"]);
    out.ok(if committed {
        "Git repository initialized"
    } else {
        "Git repository initialized (nothing committed: set user.name and user.email)"
    });
    true
}

/// Shell-quote a path for a `cd` line when it needs it.
fn shell_path(p: &Path) -> String {
    let s = p.display().to_string();
    if s.chars().all(|c| c.is_ascii_alphanumeric() || "/._-".contains(c)) {
        s
    } else {
        format!("'{}'", s.replace('\'', "'\\''"))
    }
}

/// The `--agent` summary: what was made, the rules that matter, and the
/// commands to loop on. Markdown, on stdout.
fn agent_next_steps(plan: &InitPlan, o: &Outcome, sign_in: Option<&crate::cloud::SignIn>) -> String {
    let pm = plan.pm;
    let mut s = String::new();
    let is_schema_only = plan.kind == ProjectKind::Schema;
    s.push_str(&format!("# sp00ky project `{}` is ready\n\n", plan.project_name));
    s.push_str(&format!("Directory: `{}`. Run every command below from there:\n\n", plan.dir.display()));
    s.push_str(&format!("```bash\ncd {}\n```\n\n", shell_path(&plan.dir)));
    if is_schema_only {
        s.push_str(&format!(
            "Schema-only project, `{}` schema, {}.\n\n",
            plan.schema.flag(),
            pm.cmd()
        ));
    } else {
        s.push_str(&format!(
            "{} app (`--template {}`), `{}` schema, {}.\n\n",
            plan.template.label(),
            plan.template.flag(),
            plan.schema.flag(),
            pm.cmd()
        ));
    }

    let mut status = Vec::new();
    if !plan.install {
        status.push(format!("dependencies not installed (`--no-install`): run `{} install` first", pm.cmd()));
    } else if !o.installed {
        status.push(format!("dependency install FAILED: run `{} install` and fix what it reports", pm.cmd()));
    }
    if plan.codegen == CodegenFormat::TypeScript && !o.generated {
        status.push("types not generated: run `npx spky generate`".to_string());
    }
    if !o.docker {
        status.push("Docker is not running: `npx spky dev` and migrations need it; everything else works without".to_string());
    }
    if !status.is_empty() {
        s.push_str("Status:\n");
        for line in status {
            s.push_str(&format!("- {line}\n"));
        }
        s.push('\n');
    }

    if let Some(crate::cloud::SignIn::Pending { url, code }) = sign_in {
        s.push_str("## Send the user this sign-in link now\n\n");
        s.push_str("Before you start building, give the user this link to sign in to Sp00ky Cloud with GitHub, so they do it while you work:\n\n");
        s.push_str(&format!("{url}\n\n(code `{code}`). Do not wait for it: `npx spky deploy --yes` picks the sign-in up.\n\n"));
    }

    s.push_str("## Layout\n\n");
    if is_schema_only {
        s.push_str("- `src/schema.surql`: the schema (tables, fields, auth, PERMISSIONS)\n");
        s.push_str("- `sp00ky.yml`: project config\n");
    } else {
        s.push_str("- `packages/schema/src/schema.surql`: the schema, source of truth for tables, fields, auth and PERMISSIONS\n");
        s.push_str("- `apps/app/src/schema.gen.ts`: generated from the schema; never edit it\n");
        s.push_str("- `apps/app/src/db.ts`: client config (`dbConfig`); the endpoint comes from `VITE_DB_ENDPOINT`, defaulting to the local dev stack\n");
        s.push_str("- `apps/app/src/App.tsx`: app root");
        if plan.schema.has_auth() {
            s.push_str("; `auth.tsx` signs users in, `Notes.tsx` is a live list with optimistic writes to copy and then replace");
        }
        s.push('\n');
        s.push_str("- `sp00ky.yml`: project config; `apps.web` is the app `spky dev` runs and `spky deploy` hosts\n");
    }
    s.push_str("- `AGENTS.md`: the full guide for this project. Read it before you change anything.\n\n");

    s.push_str("## Rules\n\n");
    s.push_str("1. The schema is the source of truth, permissions included: model data and access rules in `schema.surql` (`DEFINE TABLE ... PERMISSIONS`), there is no API server to write.\n");
    s.push_str("2. After every schema edit run `npx spky generate` (types), then the check loop below.\n");
    if !is_schema_only {
        s.push_str("3. Read data with live queries (`useQuery`), write with `db.create` / `db.update` / `db.delete` (optimistic, synced in the background). Never `fetch` your own data.\n");
        s.push_str("4. Record ids are `table:key` strings. Owner fields (`author`) are set by the app to the signed-in user's id and checked in PERMISSIONS.\n");
    }
    s.push('\n');

    s.push_str("## Loop until green\n\n");
    s.push_str("```bash\nnpx spky check --json\n```\n\n");
    s.push_str("Fix each check with `\"status\": \"fail\"` (it carries a `hint`), rerun, stop at `\"ok\": true`.\n\n");

    if !is_schema_only {
        s.push_str("## Run locally (needs Docker)\n\n");
        s.push_str("```bash\nnpx spky dev   # SurrealDB + sync services + the app on http://localhost:3000; runs until stopped\n```\n\n");
        s.push_str("## Build\n\n");
        s.push_str(&format!(
            "```bash\n{}   # regenerates types, then builds apps/app into apps/app/dist\n```\n\n",
            pm.run_script("build")
        ));
        s.push_str("## Deploy\n\n");
        s.push_str("```bash\nnpx spky deploy --yes\n```\n\n");
        s.push_str("With no project in `sp00ky.yml` it creates a free preview (no card) and writes its `slug:` there. A preview is live for 2 hours from its first deploy, then asleep for 7 days. Give the user the `App:` URL it prints, and tell them `npx spky claim` keeps the app (pay as you go, same URL and data). A preview hosts the app and its database only: backends, jobs, buckets and custom domains need a claimed project.\n\n");
        match sign_in {
            Some(crate::cloud::SignIn::Unavailable(why)) => s.push_str(&format!(
                "Sp00ky Cloud could not be reached to start the sign-in ({}). ",
                why.trim_end_matches('.')
            )),
            Some(crate::cloud::SignIn::Ready) => s.push_str("This machine is signed in to Sp00ky Cloud already. "),
            _ => {}
        }
        s.push_str("If deploy stops with a sign-in link, give the link to the user and run it again once they signed in; for any other command or link it prints, run the command or pass the link on.\n");
    }
    s
}

fn print_next_steps(plan: &InitPlan, o: &Outcome, out: &Out) {
    let pm_cmd = plan.pm.cmd();
    let is_schema_only = plan.kind == ProjectKind::Schema;
    let bold = |s: &str| {
        if out.color {
            format!("\x1b[1m{s}\x1b[0m")
        } else {
            s.to_string()
        }
    };
    let dim = |s: &str| {
        if out.color {
            format!("\x1b[2m{s}\x1b[0m")
        } else {
            s.to_string()
        }
    };

    println!("\n  {}", dim("Next steps:"));
    if !plan.in_place {
        println!("  {}", bold(&format!("cd {}", shell_path(&plan.dir))));
    }
    if !o.installed {
        println!("  {}", bold(&format!("{pm_cmd} install")));
    }
    if !is_schema_only && !o.generated {
        println!(
            "  {}   {}",
            bold("npx spky generate"),
            dim("# generate schema types")
        );
    }
    if !is_schema_only && o.migration != Some(true) {
        println!(
            "  {}   {}",
            bold("npx spky migrate create initial"),
            dim("# create the initial migration (needs Docker)")
        );
    }
    if is_schema_only {
        println!("  {}", bold("npx spky dev"));
    } else {
        println!(
            "  {}   {}",
            bold("npx spky dev"),
            dim("# start the Sp00ky dev stack + app (needs Docker)")
        );
        println!(
            "  {}   {}",
            bold("npx spky check"),
            dim("# schema, types, typecheck: run after every change")
        );
    }

    println!(
        "\n  {}",
        dim("AI: AGENTS.md and CLAUDE.md describe this project to coding agents.")
    );
    println!();
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------
//
// Three layers of coverage:
//   1. Flag resolution: what is prompted, what is defaulted, what is refused,
//      with and without someone to ask.
//   2. Per-config sanity: each generated config renders into its expected
//      format and parses with the canonical project parser.
//   3. Full e2e scaffolds into a tempdir for both frameworks, walking the tree.
#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::Sp00kyConfig;
    use serde_json::Value as JsonValue;
    use std::path::Path;
    use tempfile::TempDir;

    // --- Helpers ---

    fn render_root_pkg(pm: PackageManager, project: &str) -> String {
        let app_pkg = format!("@{}/app", project);
        render(
            templates::ROOT_PACKAGE_JSON,
            &[
                ("PROJECT_NAME", project),
                ("VERSION", VERSION),
                ("APP_DEV_CMD", &pm.run_filter(&app_pkg, "dev")),
                ("APP_BUILD_CMD", &pm.run_filter(&app_pkg, "build")),
                ("WORKSPACES_BLOCK", &workspaces_block(pm)),
                ("OVERRIDES_BLOCK", &overrides_block(pm, VERSION)),
            ],
        )
    }

    fn parse_json(label: &str, raw: &str) -> JsonValue {
        serde_json::from_str(raw)
            .unwrap_or_else(|e| panic!("{} did not parse as JSON: {}\n---\n{}", label, e, raw))
    }

    fn parse_sp00ky_yml(raw: &str) -> Sp00kyConfig {
        serde_yaml::from_str::<Sp00kyConfig>(raw)
            .unwrap_or_else(|e| panic!("sp00ky.yml did not parse: {}\n---\n{}", e, raw))
    }

    fn assert_no_unrendered_placeholders(label: &str, raw: &str) {
        assert!(
            !raw.contains("{{"),
            "{} still has unrendered template placeholders:\n{}",
            label,
            raw
        );
    }

    fn read(root: &Path, rel: &str) -> String {
        fs::read_to_string(root.join(rel))
            .unwrap_or_else(|e| panic!("missing scaffolded file {}: {}", rel, e))
    }

    fn opts(name: &str, template: Template, schema: SchemaTemplate, pm: PackageManager) -> ScaffoldOptions {
        ScaffoldOptions {
            project_name: name.to_string(),
            is_schema_only: false,
            template,
            schema_template: schema,
            codegen_format: CodegenFormat::TypeScript,
            pm,
        }
    }

    /// An `Ask` that fails the test if anything is asked.
    struct NeverAsk;
    impl Ask for NeverAsk {
        fn name(&mut self) -> Result<String> {
            panic!("asked for the name")
        }
        fn kind(&mut self) -> Result<ProjectKind> {
            panic!("asked for the kind")
        }
        fn template(&mut self) -> Result<Template> {
            panic!("asked for the template")
        }
        fn schema(&mut self) -> Result<SchemaTemplate> {
            panic!("asked for the schema")
        }
        fn codegen(&mut self) -> Result<CodegenFormat> {
            panic!("asked for the codegen format")
        }
        fn pm(&mut self) -> PackageManager {
            panic!("asked for the package manager")
        }
        fn git(&mut self) -> bool {
            panic!("asked about git")
        }
        fn install(&mut self, _: PackageManager) -> bool {
            panic!("asked about installing")
        }
    }

    /// An `Ask` that records what it was asked and gives fixed answers.
    #[derive(Default)]
    struct Scripted {
        asked: Vec<&'static str>,
    }
    impl Ask for Scripted {
        fn name(&mut self) -> Result<String> {
            self.asked.push("name");
            Ok("asked-app".into())
        }
        fn kind(&mut self) -> Result<ProjectKind> {
            self.asked.push("kind");
            Ok(ProjectKind::Full)
        }
        fn template(&mut self) -> Result<Template> {
            self.asked.push("template");
            Ok(Template::React)
        }
        fn schema(&mut self) -> Result<SchemaTemplate> {
            self.asked.push("schema");
            Ok(SchemaTemplate::Example)
        }
        fn codegen(&mut self) -> Result<CodegenFormat> {
            self.asked.push("codegen");
            Ok(CodegenFormat::Dart)
        }
        fn pm(&mut self) -> PackageManager {
            self.asked.push("pm");
            PackageManager::Pnpm
        }
        fn git(&mut self) -> bool {
            self.asked.push("git");
            false
        }
        fn install(&mut self, _: PackageManager) -> bool {
            self.asked.push("install");
            false
        }
    }

    fn args(name: Option<&str>) -> InitArgs {
        InitArgs {
            name: name.map(str::to_string),
            ..Default::default()
        }
    }

    // --- 1. Flag resolution and the non-TTY rules ---

    #[test]
    fn unattended_when_agent_yes_or_either_stream_is_not_a_terminal() {
        assert!(!is_unattended(false, false, true, true), "a person at a terminal is asked");
        assert!(is_unattended(true, false, true, true), "--agent never prompts");
        assert!(is_unattended(false, true, true, true), "--yes never prompts");
        assert!(is_unattended(false, false, false, true), "no stdin terminal");
        assert!(is_unattended(false, false, true, false), "no stdout terminal");
    }

    #[test]
    fn unattended_takes_every_default() {
        let cwd = Path::new("/work");
        let plan = resolve(&args(Some("demo")), None, PackageManager::Npm, cwd).unwrap();
        assert_eq!(plan.dir, cwd.join("demo"));
        assert_eq!(plan.project_name, "demo");
        assert_eq!(plan.kind, ProjectKind::Full);
        assert_eq!(plan.template, Template::Solid);
        assert_eq!(plan.schema, SchemaTemplate::Minimal);
        assert_eq!(plan.codegen, CodegenFormat::TypeScript);
        assert_eq!(plan.pm, PackageManager::Npm);
        assert!(plan.git && plan.install && !plan.in_place);
    }

    #[test]
    fn unattended_uses_the_launchers_package_manager() {
        let plan = resolve(&args(Some("demo")), None, PackageManager::Bun, Path::new("/w")).unwrap();
        assert_eq!(plan.pm, PackageManager::Bun);
    }

    #[test]
    fn unattended_without_a_name_names_the_argument() {
        let err = resolve(&args(None), None, PackageManager::Npm, Path::new("/w"))
            .unwrap_err()
            .to_string();
        assert!(err.contains("missing project name"), "{err}");
        assert!(err.contains("spky init my-app"), "{err}");
    }

    #[test]
    fn flags_are_never_asked_even_with_someone_to_ask() {
        let a = InitArgs {
            name: Some("flagged".into()),
            template: Some(Template::React),
            schema: Some(SchemaTemplate::Empty),
            kind: Some(ProjectKind::Full),
            codegen: None,
            pm: Some(PackageManager::Pnpm),
            no_git: true,
            no_install: true,
            agent: false,
        };
        let plan = resolve(&a, Some(&mut NeverAsk), PackageManager::Npm, Path::new("/w")).unwrap();
        assert_eq!(plan.template, Template::React);
        assert_eq!(plan.schema, SchemaTemplate::Empty);
        assert_eq!(plan.pm, PackageManager::Pnpm);
        assert!(!plan.git && !plan.install);
    }

    #[test]
    fn a_person_is_asked_only_what_no_flag_answered() {
        let mut ask = Scripted::default();
        let a = InitArgs {
            template: Some(Template::Solid),
            ..Default::default()
        };
        let plan = resolve(&a, Some(&mut ask), PackageManager::Npm, Path::new("/w")).unwrap();
        // --template implies a full project, so the kind is not asked either.
        assert_eq!(ask.asked, vec!["name", "schema", "pm", "git", "install"]);
        assert_eq!(plan.project_name, "asked-app");
        assert_eq!(plan.template, Template::Solid);
        assert_eq!(plan.schema, SchemaTemplate::Example);
        assert_eq!(plan.pm, PackageManager::Pnpm);
        assert!(!plan.git && !plan.install);
    }

    #[test]
    fn a_full_project_asks_no_codegen_and_a_schema_project_no_template() {
        let mut ask = Scripted::default();
        let a = InitArgs {
            name: Some("s".into()),
            kind: Some(ProjectKind::Schema),
            ..Default::default()
        };
        let plan = resolve(&a, Some(&mut ask), PackageManager::Npm, Path::new("/w")).unwrap();
        assert!(!ask.asked.contains(&"template"));
        assert!(ask.asked.contains(&"codegen"));
        assert_eq!(plan.codegen, CodegenFormat::Dart);

        let mut ask = Scripted::default();
        let plan = resolve(&args(Some("f")), Some(&mut ask), PackageManager::Npm, Path::new("/w")).unwrap();
        assert!(!ask.asked.contains(&"codegen"));
        assert_eq!(plan.codegen, CodegenFormat::TypeScript);
    }

    #[test]
    fn contradictory_flags_are_refused() {
        let a = InitArgs {
            name: Some("x".into()),
            kind: Some(ProjectKind::Schema),
            template: Some(Template::React),
            ..Default::default()
        };
        assert!(resolve(&a, None, PackageManager::Npm, Path::new("/w")).is_err());

        let a = InitArgs {
            name: Some("x".into()),
            codegen: Some(CodegenFormat::Dart),
            ..Default::default()
        };
        let err = resolve(&a, None, PackageManager::Npm, Path::new("/w")).unwrap_err().to_string();
        assert!(err.contains("--codegen"), "{err}");

        // TypeScript is what a full project generates anyway.
        let a = InitArgs {
            name: Some("x".into()),
            codegen: Some(CodegenFormat::TypeScript),
            ..Default::default()
        };
        assert!(resolve(&a, None, PackageManager::Npm, Path::new("/w")).is_ok());
    }

    #[test]
    fn project_names_must_be_npm_scope_safe() {
        for good in ["demo", "my-app", "app2", "a.b_c"] {
            validate_project_name(good).unwrap_or_else(|e| panic!("{good}: {e}"));
        }
        for bad in ["", "My App", "-x", "app/sub", "Demo", "café"] {
            assert!(validate_project_name(bad).is_err(), "{bad:?} should be refused");
        }
        let err = resolve(&args(Some("Bad Name")), None, PackageManager::Npm, Path::new("/w"))
            .unwrap_err()
            .to_string();
        assert!(err.contains("invalid project name"), "{err}");
    }

    #[test]
    fn init_dot_scaffolds_in_place_with_the_directory_name() {
        let plan = resolve(&args(Some(".")), None, PackageManager::Npm, Path::new("/home/u/My Cool App"))
            .unwrap();
        assert!(plan.in_place);
        assert_eq!(plan.dir, Path::new("/home/u/My Cool App"));
        assert_eq!(plan.project_name, "my-cool-app");
    }

    #[test]
    fn existing_non_empty_directories_are_never_replaced_unattended() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().join("taken");
        fs::create_dir_all(&dir).unwrap();
        let plan = resolve(&args(Some("taken")), None, PackageManager::Npm, tmp.path()).unwrap();
        // Empty: reused.
        prepare_dir(&plan, true).unwrap();
        fs::write(dir.join("keep.txt"), "mine").unwrap();
        let err = prepare_dir(&plan, true).unwrap_err().to_string();
        assert!(err.contains("not empty"), "{err}");
        assert!(dir.join("keep.txt").exists(), "nothing was deleted");
    }

    // --- 2. Per-config sanity ---

    #[test]
    fn root_package_json_pnpm_is_valid_json_with_pnpm_overrides() {
        let raw = render_root_pkg(PackageManager::Pnpm, "myproj");
        assert_no_unrendered_placeholders("root pkg (pnpm)", &raw);
        let v = parse_json("root pkg (pnpm)", &raw);

        assert_eq!(v["name"], "myproj");
        assert_eq!(v["private"], true);
        assert_eq!(v["dependencies"]["@spooky-sync/cli"], VERSION);
        assert!(
            v["pnpm"]["overrides"]["@spooky-sync/core"].is_string(),
            "pnpm.overrides should hold sp00ky package pins"
        );
        assert!(v.get("workspaces").is_none(), "pnpm variant uses pnpm-workspace.yaml");
        assert!(v.get("overrides").is_none());
        let dev_app = v["scripts"]["dev:app"].as_str().unwrap();
        assert!(dev_app.starts_with("pnpm --filter"), "got {}", dev_app);
        assert_eq!(v["scripts"]["doctor"], "spky doctor");
        assert_eq!(v["scripts"]["check"], "spky check");
    }

    #[test]
    fn root_package_json_npm_and_bun_use_workspaces_and_overrides() {
        for (pm, prefix) in [(PackageManager::Npm, "npm run -w"), (PackageManager::Bun, "bun run --filter")] {
            let raw = render_root_pkg(pm, "myproj");
            assert_no_unrendered_placeholders("root pkg", &raw);
            let v = parse_json("root pkg", &raw);
            let ws = v["workspaces"].as_array().expect("workspaces array");
            let labels: Vec<&str> = ws.iter().map(|w| w.as_str().unwrap()).collect();
            assert!(labels.contains(&"apps/*") && labels.contains(&"packages/*"));
            assert!(v["overrides"]["@spooky-sync/core"].is_string());
            assert!(v.get("pnpm").is_none());
            let dev_app = v["scripts"]["dev:app"].as_str().unwrap();
            assert!(dev_app.starts_with(prefix), "got {}", dev_app);
            // CLI is a runtime dependency so `npx spky` resolves from node_modules/.bin
            assert_eq!(v["dependencies"]["@spooky-sync/cli"], VERSION);
        }
    }

    #[test]
    fn sp00ky_yml_full_project_declares_the_web_app() {
        let client_types =
            "\nclientTypes:\n  - format: typescript\n    output: apps/app/src/schema.gen.ts";
        let raw = render(
            templates::SP00KY_YML,
            &[
                ("SCHEMA_DIR", "packages/schema"),
                ("CLIENT_TYPES_SECTION", client_types),
                ("APPS_SECTION", &apps_section(PackageManager::Pnpm)),
            ],
        );
        assert_no_unrendered_placeholders("sp00ky.yml (full)", &raw);
        let cfg = crate::backend::parse_config_with_includes(&raw, Path::new("."))
            .unwrap_or_else(|e| panic!("{e:#}\n---\n{raw}"));
        assert_eq!(cfg.client_types.len(), 1);
        let (name, web) = cfg.frontend().expect("a frontend app");
        assert_eq!(name, "web");
        assert!(web.runs_in_dev() && web.deploys());
        match &web.dev {
            Some(crate::backend::BackendDevConfig::Typed(
                crate::backend::BackendDevTypedConfig::Npm { script, workdir, port },
            )) => {
                assert_eq!(script, "dev");
                assert_eq!(workdir.as_deref(), Some("apps/app"));
                assert_eq!(*port, Some(3000));
            }
            other => panic!("unexpected dev config {other:?}"),
        }
        let deploy = web.deploy.as_ref().expect("deploy");
        assert_eq!(deploy.context.as_deref(), Some("apps/app"));
        let st = deploy.static_site.as_ref().expect("deploy.static");
        assert_eq!(st.build.as_deref(), Some("pnpm run build"));
        assert_eq!(st.dir, "dist");
        assert!(deploy.dockerfile.is_none(), "the payg path hosts a static build");
        assert!(raw.contains("mode: singlenode"));
        assert!(raw.contains("# slug:"), "slug example should stay commented");
        cfg.validate().expect("the scaffolded config validates");
    }

    #[test]
    fn sp00ky_yml_schema_only_render_parses_with_canonical_schema() {
        let raw = render(
            templates::SP00KY_YML,
            &[("SCHEMA_DIR", "."), ("CLIENT_TYPES_SECTION", ""), ("APPS_SECTION", "")],
        );
        assert_no_unrendered_placeholders("sp00ky.yml (schema-only)", &raw);
        let cfg = parse_sp00ky_yml(&raw);
        assert!(cfg.frontend().is_none());
    }

    // --- 3. Full e2e scaffolds ---

    #[test]
    fn scaffold_full_npm_solid_project_e2e() {
        let tmp = TempDir::new().expect("tempdir");
        let root = tmp.path().join("e2e-app");
        scaffold(&root, &opts("e2e-app", Template::Solid, SchemaTemplate::Minimal, PackageManager::Npm))
            .expect("scaffold succeeds");

        for rel in [
            "sp00ky.yml",
            "package.json",
            ".gitignore",
            "AGENTS.md",
            "CLAUDE.md",
            "packages/schema/package.json",
            "packages/schema/src/schema.surql",
            "packages/schema/.gitignore",
            "apps/app/package.json",
            "apps/app/vite.config.ts",
            "apps/app/tsconfig.json",
            "apps/app/index.html",
            "apps/app/src/main.tsx",
            "apps/app/src/App.tsx",
            "apps/app/src/auth.tsx",
            "apps/app/src/Notes.tsx",
            "apps/app/src/db.ts",
            "apps/app/src/vite-env.d.ts",
            "apps/app/src/schema.gen.ts",
        ] {
            assert!(root.join(rel).exists(), "expected scaffolded file missing: {}", rel);
        }
        assert!(!root.join("pnpm-workspace.yaml").exists());
        assert!(
            !root.join(".claude/settings.local.json").exists(),
            "MCP config does not belong in .claude/settings.local.json"
        );

        let cfg = parse_sp00ky_yml(&read(&root, "sp00ky.yml"));
        assert_eq!(cfg.client_types[0].output, "apps/app/src/schema.gen.ts");
        let st = cfg.frontend().unwrap().1.deploy.as_ref().unwrap().static_site.clone().unwrap();
        assert_eq!(st.build.as_deref(), Some("npm run build"));

        let root_v = parse_json("root pkg", &read(&root, "package.json"));
        assert_eq!(root_v["name"], "e2e-app");
        assert!(root_v["scripts"]["dev:app"].as_str().unwrap().contains("@e2e-app/app"));

        let app_pkg = read(&root, "apps/app/package.json");
        assert_no_unrendered_placeholders("app package.json", &app_pkg);
        let app_v = parse_json("app pkg", &app_pkg);
        assert_eq!(app_v["name"], "@e2e-app/app");
        assert_eq!(app_v["dependencies"]["@spooky-sync/client-solid"], VERSION);
        assert!(app_v["scripts"]["typecheck"].is_string());

        // Every app source rendered, and the db config reads the deploy's env.
        for rel in ["apps/app/src/App.tsx", "apps/app/src/Notes.tsx", "apps/app/src/db.ts"] {
            assert_no_unrendered_placeholders(rel, &read(&root, rel));
        }
        let db = read(&root, "apps/app/src/db.ts");
        assert!(db.contains("from '@spooky-sync/client-solid'"));
        assert!(db.contains("import.meta.env.VITE_DB_ENDPOINT ?? 'ws://localhost:8666/rpc'"));
        assert!(db.contains("import.meta.env.VITE_DB_NS ?? 'main'"));
        let notes = read(&root, "apps/app/src/Notes.tsx");
        assert!(notes.contains("db.query('note')") && notes.contains("author: me,"));

        let vite = read(&root, "apps/app/vite.config.ts");
        assert!(!vite.contains("top-level-await"));
        assert!(vite.contains("'@spooky-sync/client-solid'") && vite.contains("'@sqlite.org/sqlite-wasm'"));
        assert!(vite.contains("'@spooky-sync/core > pino'"));

        // Agent files.
        let claude = read(&root, "CLAUDE.md");
        assert!(claude.starts_with("@AGENTS.md"), "CLAUDE.md imports AGENTS.md");
        let agents = read(&root, "AGENTS.md");
        assert!(agents.contains("npx spky check --json"));
        assert!(agents.contains("SolidJS"));
        assert!(agents.contains("npm install"));
        assert!(agents.contains("### `note`"), "lists the schema's tables");
        assert!(!agents.contains("spky create"), "stale command");
    }

    #[test]
    fn scaffold_full_react_project_shares_everything_outside_the_app() {
        let tmp = TempDir::new().expect("tempdir");
        let solid = tmp.path().join("same");
        let react = tmp.path().join("react/same");
        scaffold(&solid, &opts("same", Template::Solid, SchemaTemplate::Minimal, PackageManager::Pnpm)).unwrap();
        scaffold(&react, &opts("same", Template::React, SchemaTemplate::Minimal, PackageManager::Pnpm)).unwrap();

        for rel in [
            "sp00ky.yml",
            "package.json",
            "pnpm-workspace.yaml",
            ".gitignore",
            "CLAUDE.md",
            "packages/schema/src/schema.surql",
            "packages/schema/package.json",
            "apps/app/index.html",
            "apps/app/tailwind.config.js",
            "apps/app/src/global.css",
        ] {
            assert_eq!(read(&solid, rel), read(&react, rel), "{rel} differs between templates");
        }

        let app_v = parse_json("react app pkg", &read(&react, "apps/app/package.json"));
        assert_eq!(app_v["dependencies"]["@spooky-sync/client-react"], VERSION);
        assert!(app_v["dependencies"]["react"].is_string());
        assert!(app_v["devDependencies"]["@vitejs/plugin-react"].is_string());
        for rel in ["apps/app/src/App.tsx", "apps/app/src/Notes.tsx", "apps/app/src/auth.tsx", "apps/app/src/db.ts"] {
            let src = read(&react, rel);
            assert_no_unrendered_placeholders(rel, &src);
            assert!(!src.contains("solid-js"), "{rel} imports Solid in the React template");
        }
        assert!(read(&react, "apps/app/src/db.ts").contains("from '@spooky-sync/client-react'"));
        assert!(read(&react, "apps/app/tsconfig.json").contains("react-jsx"));
        let agents = read(&react, "AGENTS.md");
        assert!(agents.contains("React") && agents.contains("@spooky-sync/client-react"));
        assert!(agents.contains("pnpm install"));
    }

    #[test]
    fn scaffold_example_schema_lists_threads_and_empty_schema_has_no_auth() {
        let tmp = TempDir::new().unwrap();
        let root = tmp.path().join("ex");
        scaffold(&root, &opts("ex", Template::React, SchemaTemplate::Example, PackageManager::Npm)).unwrap();
        let notes = read(&root, "apps/app/src/Notes.tsx");
        assert!(notes.contains("db.query('thread')"));
        assert!(notes.contains("content: value,"));

        let root = tmp.path().join("empty");
        scaffold(&root, &opts("empty", Template::Solid, SchemaTemplate::Empty, PackageManager::Npm)).unwrap();
        assert!(!root.join("apps/app/src/auth.tsx").exists());
        assert!(!root.join("apps/app/src/Notes.tsx").exists());
        assert_no_unrendered_placeholders("App.tsx", &read(&root, "apps/app/src/App.tsx"));
    }

    #[test]
    fn scaffold_schema_only_project_writes_yml_at_root() {
        let tmp = TempDir::new().expect("tempdir");
        let root = tmp.path().join("schema-only");
        let o = ScaffoldOptions {
            project_name: "schema-only".to_string(),
            is_schema_only: true,
            template: Template::Solid,
            schema_template: SchemaTemplate::Minimal,
            codegen_format: CodegenFormat::Dart,
            pm: PackageManager::Npm,
        };
        scaffold(&root, &o).expect("scaffold succeeds");

        assert!(root.join("sp00ky.yml").exists());
        assert!(root.join("package.json").exists());
        assert!(root.join("src/schema.surql").exists());
        assert!(root.join("AGENTS.md").exists());
        assert!(!root.join("apps/app/package.json").exists());

        let cfg = parse_sp00ky_yml(&read(&root, "sp00ky.yml"));
        assert_eq!(cfg.client_types.len(), 1);
        assert_eq!(cfg.client_types[0].output, "./schema.gen.dart");
        let pkg = parse_json("schema pkg", &read(&root, "package.json"));
        assert_eq!(pkg["scripts"]["dev"], "spky dev", "the binary is spky, not sp00ky");
    }

    #[test]
    fn agent_next_steps_name_the_loop_and_the_paths() {
        let plan = resolve(&args(Some("demo")), None, PackageManager::Npm, Path::new("/w")).unwrap();
        let md = agent_next_steps(
            &plan,
            &Outcome {
                generated: true,
                installed: true,
                migration: None,
                git: true,
                docker: false,
            },
            None,
        );
        assert!(md.starts_with("# sp00ky project `demo` is ready"));
        assert!(md.contains("cd /w/demo"));
        assert!(md.contains("npx spky check --json"));
        assert!(md.contains("packages/schema/src/schema.surql"));
        assert!(md.contains("npx spky dev"));
        assert!(md.contains("npm run build"));
        assert!(md.contains("npx spky deploy --yes"));
        assert!(md.contains("Docker is not running"));
        assert!(!md.contains('\x1b'), "no ANSI in agent output");
        assert!(!md.contains('\u{2014}'), "no em dashes");
    }

    #[test]
    fn agent_next_steps_put_a_pending_sign_in_before_the_layout() {
        let plan = resolve(&args(Some("demo")), None, PackageManager::Npm, Path::new("/w")).unwrap();
        let o = Outcome {
            generated: true,
            installed: true,
            migration: None,
            git: true,
            docker: true,
        };
        let pending = crate::cloud::SignIn::Pending {
            url: "https://console.example/login?code=ABCD-1234".into(),
            code: "ABCD-1234".into(),
        };
        let md = agent_next_steps(&plan, &o, Some(&pending));
        let link = md.find("https://console.example/login?code=ABCD-1234").expect("the link is shown");
        assert!(link < md.find("## Layout").unwrap(), "the link comes before the work");
        assert!(md.contains("free preview") && md.contains("npx spky claim"));
        assert!(!md.contains('\u{2014}'), "no em dashes");

        let md = agent_next_steps(&plan, &o, Some(&crate::cloud::SignIn::Ready));
        assert!(!md.contains("sign-in link now"));
        assert!(md.contains("signed in to Sp00ky Cloud already"));
    }
}
