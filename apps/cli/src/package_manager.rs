//! Package manager detection and docker availability checks for `spky init`,
//! `spky dev` and `spky check`.
//!
//! `spky init` picks the package manager from `--pm`, else from the tool that
//! launched it (`npm_config_user_agent`: `npx` says npm, `pnpm dlx` says pnpm,
//! `bunx` says bun), else asks a person at a terminal whether to use pnpm when
//! it is installed, else npm. `spky dev` and `spky check` read it back from the
//! project's lockfile / workspace file ([`detect_in_project`]), so a project
//! scaffolded for npm never has its scripts run through pnpm.

use std::path::Path;
use std::process::{Command, Stdio};

#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum PackageManager {
    Npm,
    Pnpm,
    Bun,
}

impl PackageManager {
    pub fn cmd(self) -> &'static str {
        match self {
            Self::Npm => "npm",
            Self::Pnpm => "pnpm",
            Self::Bun => "bun",
        }
    }

    /// Run a script inside a specific workspace package.
    pub fn run_filter(self, pkg: &str, script: &str) -> String {
        match self {
            Self::Npm => format!("npm run -w {} {}", pkg, script),
            Self::Pnpm => format!("pnpm --filter {} {}", pkg, script),
            Self::Bun => format!("bun run --filter {} {}", pkg, script),
        }
    }

    /// Run a top-level script.
    pub fn run_script(self, script: &str) -> String {
        match self {
            Self::Npm => format!("npm run {}", script),
            Self::Pnpm => format!("pnpm {}", script),
            Self::Bun => format!("bun run {}", script),
        }
    }

    /// The argv that runs `script` from the package in the current directory,
    /// for `Command::new(pm.cmd()).args(..)`.
    pub fn run_args(self, script: &str) -> Vec<String> {
        vec!["run".to_string(), script.to_string()]
    }

    /// Run an arbitrary binary (typically the locally-installed `spky`).
    #[allow(dead_code)]
    pub fn exec(self, cmd: &str) -> String {
        match self {
            Self::Npm => format!("npx {}", cmd),
            Self::Pnpm => format!("pnpm exec {}", cmd),
            Self::Bun => format!("bunx {}", cmd),
        }
    }

    /// The package manager named by an `npm_config_user_agent` value, the
    /// variable every package manager sets for the scripts and binaries it
    /// runs (`pnpm/9.12.0 npm/? node/v22.1.0 darwin arm64`).
    pub fn from_user_agent(ua: &str) -> Option<Self> {
        let name = ua.split('/').next()?.trim();
        match name {
            "npm" => Some(Self::Npm),
            "pnpm" => Some(Self::Pnpm),
            "bun" => Some(Self::Bun),
            _ => None,
        }
    }
}

pub fn is_on_path(bin: &str) -> bool {
    Command::new(bin)
        .arg("--version")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .map(|s| s.success())
        .unwrap_or(false)
}

/// The package manager that launched this process, from `npm_config_user_agent`.
pub fn from_launcher() -> Option<PackageManager> {
    std::env::var("npm_config_user_agent")
        .ok()
        .and_then(|ua| PackageManager::from_user_agent(&ua))
}

/// Choose a package manager for a new project, for a person at a terminal:
/// the launcher's, else ask whether to use pnpm when it is installed, else npm.
pub fn detect_preferred() -> PackageManager {
    if let Some(pm) = from_launcher() {
        return pm;
    }
    let pnpm = is_on_path("pnpm");
    let npm = is_on_path("npm");

    if pnpm && !npm {
        return PackageManager::Pnpm;
    }
    if pnpm {
        let use_pnpm = crate::ui::prefer("pnpm detected. Use it instead of npm?", true).unwrap_or(true);
        if use_pnpm {
            return PackageManager::Pnpm;
        }
    }
    PackageManager::Npm
}

/// Choose a package manager without asking anyone: the launcher's, else npm.
pub fn detect_unattended() -> PackageManager {
    from_launcher().unwrap_or(PackageManager::Npm)
}

/// The package manager a project uses, read from the nearest directory at or
/// above `dir` that holds a lockfile or a pnpm workspace file. `None` when no
/// such marker exists (a project that was never installed).
pub fn detect_in_project(dir: &Path) -> Option<PackageManager> {
    let start = dir.canonicalize().unwrap_or_else(|_| dir.to_path_buf());
    for d in start.ancestors() {
        if let Some(pm) = marker_in(d) {
            return Some(pm);
        }
    }
    None
}

/// [`detect_in_project`], falling back to npm.
pub fn for_project(dir: &Path) -> PackageManager {
    detect_in_project(dir).unwrap_or(PackageManager::Npm)
}

fn marker_in(d: &Path) -> Option<PackageManager> {
    if d.join("pnpm-lock.yaml").exists() || d.join("pnpm-workspace.yaml").exists() {
        return Some(PackageManager::Pnpm);
    }
    if d.join("bun.lock").exists() || d.join("bun.lockb").exists() {
        return Some(PackageManager::Bun);
    }
    if d.join("package-lock.json").exists() {
        return Some(PackageManager::Npm);
    }
    None
}

/// True iff `docker info` exits 0, i.e. the daemon is reachable.
/// Used as a pre-flight before `migrate create` and as a doctor warning.
pub fn docker_available() -> bool {
    Command::new("docker")
        .arg("info")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .map(|s| s.success())
        .unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use tempfile::TempDir;

    #[test]
    fn user_agent_names_the_launcher() {
        assert_eq!(
            PackageManager::from_user_agent("pnpm/9.12.0 npm/? node/v22.1.0 darwin arm64"),
            Some(PackageManager::Pnpm)
        );
        assert_eq!(
            PackageManager::from_user_agent("npm/10.8.2 node/v22.1.0 darwin arm64 workspaces/false"),
            Some(PackageManager::Npm)
        );
        assert_eq!(
            PackageManager::from_user_agent("bun/1.1.30 npm/? node/v22.6.0 darwin arm64"),
            Some(PackageManager::Bun)
        );
        assert_eq!(PackageManager::from_user_agent("yarn/1.22.22 npm/? node/v22"), None);
        assert_eq!(PackageManager::from_user_agent(""), None);
    }

    #[test]
    fn project_package_manager_comes_from_the_nearest_marker() {
        let tmp = TempDir::new().unwrap();
        let root = tmp.path();
        let app = root.join("apps/app");
        fs::create_dir_all(&app).unwrap();
        assert_eq!(detect_in_project(&app), None);
        assert_eq!(for_project(&app), PackageManager::Npm);

        fs::write(root.join("pnpm-workspace.yaml"), "packages: []\n").unwrap();
        assert_eq!(detect_in_project(&app), Some(PackageManager::Pnpm));

        fs::remove_file(root.join("pnpm-workspace.yaml")).unwrap();
        fs::write(root.join("bun.lock"), "{}").unwrap();
        assert_eq!(detect_in_project(&app), Some(PackageManager::Bun));

        // A marker closer to the start wins over one further up.
        fs::write(app.join("package-lock.json"), "{}").unwrap();
        assert_eq!(detect_in_project(&app), Some(PackageManager::Npm));
    }

    #[test]
    fn bun_scripts_use_bun_run() {
        assert_eq!(
            PackageManager::Bun.run_filter("@x/app", "build"),
            "bun run --filter @x/app build"
        );
        assert_eq!(PackageManager::Bun.exec("spky check"), "bunx spky check");
        assert_eq!(PackageManager::Pnpm.run_script("dev"), "pnpm dev");
    }
}
