use std::fs;
use std::io::IsTerminal;
use std::path::PathBuf;
use std::thread;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use argon2::{Algorithm, Argon2, Params, Version};
use rand::RngCore;
use serde::{Deserialize, Serialize};

use crate::backend::{self, BackendDevConfig, BackendDevTypedConfig, DeployEnv, HostingMode};
use crate::surreal_client::MigrationDB;
use crate::{
    CloudBackupCommands, CloudBillingCommands, CloudDomainCommands, CloudKeyCommands,
    CloudLinkCommands, CloudTeamCommands, CloudVaultCommands, DbCommands, DbUpgradeCommands,
    EnvCommands, EnvResetCommands,
    NoticeCommands,
};

/// Load vault environment variables for dev mode via the Cloud API.
/// Returns key-value pairs. Returns empty vec (with warning) if not logged in or vault not initialized.
pub fn load_vault_envs_for_dev() -> Vec<(String, String)> {
    load_vault_secrets(false)
}

/// Load PRODUCTION vault secrets as `(KEY, VALUE)` pairs for `{{KEY}}` placeholder
/// substitution in migrations at apply time (`spky migrate prod` + cloud deploy).
/// Same resolution as dev (login creds + project slug + vault passphrase) but the
/// production environment. Returns empty (with a warning) on any failure; the
/// apply layer then fails loudly on any unresolved placeholder, so an empty result
/// never silently writes a literal `{{...}}` (e.g. a broken JWT signing key).
pub fn load_vault_secrets_for_prod() -> Vec<(String, String)> {
    load_vault_secrets(true)
}

/// Shared vault loader: resolve login + project (sp00ky.yml slug) + vault
/// passphrase, then load the vault variables for the given environment. Returns
/// empty (with a warning) if not logged in, the project can't be resolved, or the
/// vault is unavailable.
fn load_vault_secrets(prod: bool) -> Vec<(String, String)> {
    let creds = match load_credentials() {
        Some(c) => c,
        None => {
            eprintln!("  Warning: Not logged in to Sp00ky Cloud. Skipping vault env vars. Run `spky cloud login` first.");
            return Vec::new();
        }
    };
    let mut client = CloudClient::new(&creds);

    // Resolve project
    let pid = match resolve_project_id_quiet(&mut client) {
        Some(pid) => pid,
        None => {
            eprintln!("  Warning: Could not resolve cloud project. Skipping vault env vars.");
            return Vec::new();
        }
    };

    let derived_key = match get_derived_key(&mut client) {
        Ok(dk) => dk,
        Err(e) => {
            eprintln!(
                "  Warning: Could not load vault passphrase: {}. Skipping vault env vars.",
                e
            );
            return Vec::new();
        }
    };

    let environment = if prod { "production" } else { "development" };
    let resp = match client.post(
        &format!("/v1/projects/{}/envs/load", pid),
        &serde_json::json!({ "derived_key": derived_key, "environment": environment }),
    ) {
        Ok(r) => r,
        Err(e) => {
            eprintln!("  Warning: Could not load vault env vars: {}. Skipping.", e);
            return Vec::new();
        }
    };

    let data: serde_json::Value = match resp.into_json() {
        Ok(d) => d,
        Err(_) => return Vec::new(),
    };

    let mut result = Vec::new();
    if let Some(vars) = data["variables"].as_object() {
        for (key, value) in vars {
            if let Some(val) = value.as_str() {
                result.push((key.clone(), val.to_string()));
            }
        }
    }
    result
}

/// Quietly resolve the project ID from sp00ky.yml slug, without prompts.
fn resolve_project_id_quiet(client: &mut CloudClient) -> Option<String> {
    let config_path = std::env::current_dir().ok()?.join("sp00ky.yml");
    if !config_path.exists() {
        return None;
    }
    let config = backend::load_config(&config_path);
    let slug = config.slug?;
    let project = fetch_project(client, &slug).ok()??;
    Some(project_id(&project))
}

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------

// The control plane every hosted project runs on today. `api.sp00ky.cloud`
// has no DNS record yet (the production stage was never stood up), so a
// default pointing there failed every first `spky login` and `spky deploy`
// until the user found `cloudApi:`. Move this back once production exists.
const DEFAULT_API_URL: &str = "https://api-stg.sp00ky.cloud";
const CREDENTIALS_FILE: &str = "credentials.json";
const SP00KY_DIR: &str = ".sp00ky";

pub(crate) fn api_base_url() -> String {
    // Priority: env var > sp00ky.yml cloudApi > default
    if let Ok(url) = std::env::var("SP00KY_CLOUD_API") {
        return url;
    }
    if let Ok(cwd) = std::env::current_dir() {
        let config = backend::load_config(&cwd.join("sp00ky.yml"));
        if let Some(url) = config.cloud_api {
            return url;
        }
    }
    DEFAULT_API_URL.to_string()
}

/// Derive the SurrealDB WebSocket endpoint for a project.
/// api-stg.sp00ky.cloud → wss://{slug}-db.stg.spky.cloud/rpc
/// api.sp00ky.cloud → wss://{slug}-db.spky.cloud/rpc
fn derive_db_ws_endpoint(api_url: &str, slug: &str) -> Option<String> {
    let host = api_url
        .strip_prefix("https://")
        .or(api_url.strip_prefix("http://"))?
        .split('/')
        .next()?;

    if let Some(stage) = host
        .strip_prefix("api-")
        .and_then(|h| h.strip_suffix(".sp00ky.cloud"))
    {
        // Staging: api-stg.sp00ky.cloud → {slug}-db.stg.spky.cloud
        Some(format!("wss://{}-db.{}.spky.cloud/rpc", slug, stage))
    } else if host.ends_with(".sp00ky.cloud") {
        // Production: api.sp00ky.cloud → {slug}-db.spky.cloud
        Some(format!("wss://{}-db.spky.cloud/rpc", slug))
    } else {
        None
    }
}

/// The room relay of a project (`relay: true`), which the control plane
/// exposes as the backend it is deployed as, `spky-relay`.
/// api-stg.sp00ky.cloud → wss://{slug}-spky-relay.stg.spky.cloud/room
/// api.sp00ky.cloud → wss://{slug}-spky-relay.spky.cloud/room
fn derive_relay_ws_endpoint(api_url: &str, slug: &str) -> Option<String> {
    let db = derive_db_ws_endpoint(api_url, slug)?;
    let host = db.strip_prefix(&format!("wss://{}-db.", slug))?.strip_suffix("/rpc")?;
    Some(format!("wss://{}-{}.{}{}", slug, backend::RELAY_APP, host, backend::RELAY_PATH))
}

/// The free plan's SSP Worker, where the client reads and writes `r2` bucket
/// files (the control plane attaches it as `{slug}.db.<app domain>`).
/// api-stg.sp00ky.cloud → https://{slug}.db.stg.spky.cloud
/// api.sp00ky.cloud → https://{slug}.db.spky.cloud
fn derive_cf_ssp_url(api_url: &str, slug: &str) -> Option<String> {
    let host = api_url
        .strip_prefix("https://")
        .or(api_url.strip_prefix("http://"))?
        .split('/')
        .next()?;
    if let Some(stage) = host
        .strip_prefix("api-")
        .and_then(|h| h.strip_suffix(".sp00ky.cloud"))
    {
        Some(format!("https://{}.db.{}.spky.cloud", slug, stage))
    } else if host.ends_with(".sp00ky.cloud") {
        Some(format!("https://{}.db.spky.cloud", slug))
    } else {
        None
    }
}

/// The room relay of a Cloudflare project (`relay: true`): the `RelayDo`
/// Durable Object of its own Worker, on the SSP host.
/// api-stg.sp00ky.cloud → wss://{slug}.db.stg.spky.cloud/room
fn derive_cf_relay_url(api_url: &str, slug: &str) -> Option<String> {
    let ssp = derive_cf_ssp_url(api_url, slug)?;
    Some(format!("wss://{}{}", ssp.strip_prefix("https://")?, backend::RELAY_PATH))
}

/// The shared free-plan SurrealDB the control plane points a free (Cloudflare)
/// project at when sp00ky.yml names no database of its own:
/// `https://api-stg.sp00ky.cloud` -> `wss://surreal-free.stg.spky.cloud`.
/// `SP00KY_CLOUD_FREE_DB` overrides it.
fn derive_cf_shared_db_url(api_url: &str) -> Option<String> {
    if let Ok(url) = std::env::var("SP00KY_CLOUD_FREE_DB") {
        return Some(url);
    }
    let host = api_url
        .strip_prefix("https://")
        .or(api_url.strip_prefix("http://"))?
        .split('/')
        .next()?;
    if let Some(stage) = host
        .strip_prefix("api-")
        .and_then(|h| h.strip_suffix(".sp00ky.cloud"))
    {
        Some(format!("wss://surreal-free.{}.spky.cloud", stage))
    } else if host.ends_with(".sp00ky.cloud") {
        Some("wss://surreal-free.spky.cloud".to_string())
    } else {
        None
    }
}

/// Derive the upload URL for large files (bypasses Cloudflare proxy).
/// Converts "https://api-stg.sp00ky.cloud" → "https://upload-stg.spky.cloud"
/// Falls back to the API URL if no upload domain can be derived.
fn upload_base_url(api_url: &str) -> String {
    if let Ok(url) = std::env::var("SP00KY_CLOUD_UPLOAD") {
        return url;
    }
    // Try to derive: api-{stage}.sp00ky.cloud → upload-{stage}.spky.cloud
    if let Some(host) = api_url
        .strip_prefix("https://")
        .or(api_url.strip_prefix("http://"))
    {
        let host = host.split('/').next().unwrap_or(host);
        if let Some(stage) = host
            .strip_prefix("api-")
            .and_then(|h| h.strip_suffix(".sp00ky.cloud"))
        {
            return format!("https://upload.{}.spky.cloud", stage);
        }
        if host == "api.sp00ky.cloud" {
            return "https://upload.spky.cloud".to_string();
        }
    }
    api_url.to_string()
}

/// Bodies up to this size go through the API host, which sits behind
/// Cloudflare, instead of the direct upload host. From far from the Hetzner
/// host (a laptop in the US) one TCP connection across the ocean crawls: an
/// 11 MB frontend took 200 s direct and 36 s through Cloudflare (measured
/// 2026-12-13), and that upload was most of a pay-as-you-go deploy. Cloudflare
/// refuses request bodies over 100 MB, so larger ones keep the direct host.
const EDGE_UPLOAD_MAX_BYTES: usize = 90 * 1024 * 1024;

/// Where an upload of `bytes` goes: the API host (through Cloudflare's edge)
/// when it fits, else the direct upload host. `SP00KY_CLOUD_UPLOAD` wins.
fn upload_url_for(api_url: &str, bytes: usize) -> String {
    if std::env::var_os("SP00KY_CLOUD_UPLOAD").is_none() && bytes <= EDGE_UPLOAD_MAX_BYTES {
        return api_url.to_string();
    }
    upload_base_url(api_url)
}

fn credentials_path() -> PathBuf {
    dirs::home_dir()
        .unwrap_or_else(|| PathBuf::from("."))
        .join(SP00KY_DIR)
        .join(CREDENTIALS_FILE)
}

// ---------------------------------------------------------------------------
// Credentials
// ---------------------------------------------------------------------------

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct Credentials {
    access_token: String,
    refresh_token: String,
}

fn load_credentials() -> Option<Credentials> {
    // API key from environment takes precedence (for CI/CD)
    if let Ok(api_key) = std::env::var("SPOOKY_API_KEY") {
        if api_key.starts_with("spk_live_") {
            return Some(Credentials {
                access_token: api_key,
                refresh_token: String::new(),
            });
        }
    }
    let path = credentials_path();
    let content = fs::read_to_string(&path).ok()?;
    serde_json::from_str(&content).ok()
}

fn save_credentials(creds: &Credentials) -> Result<()> {
    let path = credentials_path();
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).context("Failed to create ~/.sp00ky directory")?;
    }
    let json = serde_json::to_string_pretty(creds)?;
    fs::write(&path, json).context("Failed to write credentials")?;
    Ok(())
}

fn clear_credentials() -> Result<()> {
    let path = credentials_path();
    if path.exists() {
        fs::remove_file(&path).context("Failed to remove credentials file")?;
    }
    Ok(())
}

pub(crate) fn require_credentials() -> Result<Credentials> {
    load_credentials()
        .ok_or_else(|| anyhow::anyhow!("Not logged in. Run `spky login` first."))
}

// ---------------------------------------------------------------------------
// A sign-in started by one command and finished by a later one
// ---------------------------------------------------------------------------
//
// An agent cannot click a link, and should not sit in a poll loop waiting for
// a person either: its command is cut off long before they come back. So
// `spky init --agent` and `spky login --no-wait` only request the device code,
// keep it in ~/.sp00ky/pending-login.json and print the link for the person;
// the next command that needs credentials (`spky deploy`) finishes the sign-in
// from that file.

const PENDING_LOGIN_FILE: &str = "pending-login.json";
/// How long a later command polls a pending sign-in before it stops and prints
/// the link again: well inside an agent's command timeout.
const PENDING_LOGIN_WAIT: Duration = Duration::from_secs(90);

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct PendingLogin {
    /// The control plane the code belongs to; another one does not know it.
    api: String,
    device_code: String,
    user_code: String,
    /// The verification page with the code filled in.
    url: String,
    /// Seconds between polls, as the control plane asks.
    interval: u64,
    /// Unix seconds.
    expires_at: u64,
}

impl PendingLogin {
    /// Still worth polling against `api` at `now` (with a margin for the poll).
    fn usable(&self, api: &str, now: u64) -> bool {
        self.api == api && now + 15 < self.expires_at
    }
}

/// Where a sign-in stands, for `spky init --agent`'s next steps.
pub(crate) enum SignIn {
    /// Credentials are already on this machine.
    Ready,
    /// A sign-in waits for a person to open `url`.
    Pending { url: String, code: String },
    /// The control plane could not be reached; `spky deploy` tries again.
    Unavailable(String),
}

fn unix_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn pending_login_path() -> PathBuf {
    credentials_path().with_file_name(PENDING_LOGIN_FILE)
}

fn load_pending_login() -> Option<PendingLogin> {
    let content = fs::read_to_string(pending_login_path()).ok()?;
    serde_json::from_str(&content).ok()
}

fn save_pending_login(p: &PendingLogin) -> Result<()> {
    let path = pending_login_path();
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).context("Failed to create ~/.sp00ky directory")?;
    }
    fs::write(&path, serde_json::to_string_pretty(p)?)
        .context("Failed to write the pending sign-in")?;
    Ok(())
}

fn clear_pending_login() {
    let _ = fs::remove_file(pending_login_path());
}

/// The first half of a sign-in: ask the control plane for a device code.
fn request_device_code(base_url: &str) -> Result<PendingLogin> {
    let url = format!("{}/v1/auth/login", base_url);
    let resp: serde_json::Value = match ureq::post(&url)
        .set("Accept", "application/json")
        .send_json(serde_json::json!({}))
    {
        Ok(resp) => resp.into_json().context("Failed to parse login response")?,
        Err(ureq::Error::Status(code, resp)) => {
            bail!("{}", CloudClient::format_api_error(code, resp));
        }
        Err(ureq::Error::Transport(t)) => {
            bail!("Failed to connect to Sp00ky Cloud API: {}", t);
        }
    };
    let field = |k: &str| -> Result<String> {
        resp[k]
            .as_str()
            .map(str::to_string)
            .with_context(|| format!("Missing {k} in login response"))
    };
    let user_code = field("user_code")?;
    let verification_url = field("verification_url")?;
    Ok(PendingLogin {
        api: base_url.to_string(),
        device_code: field("device_code")?,
        url: format!("{}?code={}", verification_url, user_code),
        user_code,
        interval: resp["interval"].as_u64().unwrap_or(5).max(1),
        expires_at: unix_now() + resp["expires_in"].as_u64().unwrap_or(900),
    })
}

enum LoginPoll {
    Pending,
    Done(Credentials),
    Expired,
}

/// The second half: one poll of a device code.
fn poll_device_code(p: &PendingLogin) -> Result<LoginPoll> {
    let poll_url = format!("{}/v1/auth/login/poll", p.api);
    let resp = match ureq::post(&poll_url)
        .set("Accept", "application/json")
        .send_json(serde_json::json!({ "device_code": p.device_code }))
    {
        // 202: not approved yet (ureq treats every 2xx as Ok).
        Ok(resp) if resp.status() == 202 => return Ok(LoginPoll::Pending),
        Ok(resp) => resp,
        // Expired, or already used and deleted.
        Err(ureq::Error::Status(404 | 410, _)) => return Ok(LoginPoll::Expired),
        Err(ureq::Error::Status(code, resp)) => {
            let body = resp.into_string().unwrap_or_default();
            bail!("Poll failed (HTTP {}): {}", code, body);
        }
        Err(ureq::Error::Transport(t)) => {
            bail!("Connection error during polling: {}", t);
        }
    };
    let tokens: serde_json::Value = resp.into_json().context("Failed to parse token response")?;
    let token = |k: &str| -> Result<String> {
        tokens[k]
            .as_str()
            .map(str::to_string)
            .with_context(|| format!("Missing {k}"))
    };
    Ok(LoginPoll::Done(Credentials {
        access_token: token("access_token")?,
        refresh_token: token("refresh_token")?,
    }))
}

/// The pending sign-in for `api` if it is still usable, else a new one, saved.
fn pending_or_new_login(api: &str) -> Result<(PendingLogin, bool)> {
    if let Some(p) = load_pending_login().filter(|p| p.usable(api, unix_now())) {
        return Ok((p, false));
    }
    let p = request_device_code(api)?;
    save_pending_login(&p)?;
    Ok((p, true))
}

/// Start a sign-in without waiting for it, unless there is one already.
pub(crate) fn start_sign_in() -> SignIn {
    if load_credentials().is_some() {
        return SignIn::Ready;
    }
    match pending_or_new_login(&api_base_url()) {
        Ok((p, _)) => SignIn::Pending {
            url: p.url,
            code: p.user_code,
        },
        Err(e) => SignIn::Unavailable(format!("{e:#}")),
    }
}

/// `spky login --no-wait`: print the link and return; the next command that
/// needs Sp00ky Cloud finishes the sign-in.
pub fn login_no_wait() -> Result<()> {
    if load_credentials().is_some() {
        println!("Already logged in. Run `spky logout` first to sign in as someone else.");
        return Ok(());
    }
    let (p, fresh) = pending_or_new_login(&api_base_url())?;
    if fresh {
        let _ = open::that(&p.url);
    }
    println!("Sign in to Sp00ky Cloud with GitHub: {}", p.url);
    println!("Code: {}", p.user_code);
    println!("The next command that needs Sp00ky Cloud (e.g. `spky deploy`) finishes the sign-in.");
    Ok(())
}

/// No one to ask: finish a sign-in started earlier (waiting a short while for
/// the person), or start one and stop with the link for whoever can open it.
/// CI gets the old answer, since a person's link is no use there.
fn finish_sign_in_unattended() -> Result<Credentials> {
    if std::env::var_os("CI").is_some() {
        bail!("Not logged in. Run `spky login` first, or set SPOOKY_API_KEY (`spky token create`).");
    }
    let api = api_base_url();
    let (p, fresh) = pending_or_new_login(&api)?;
    if fresh {
        // On the person's own machine this puts the sign-in in front of them.
        let _ = open::that(&p.url);
    } else {
        eprintln!(
            "Waiting for the Sp00ky Cloud sign-in at {} (code {})...",
            p.url, p.user_code
        );
        let deadline = std::time::Instant::now() + PENDING_LOGIN_WAIT;
        loop {
            match poll_device_code(&p)? {
                LoginPoll::Done(creds) => {
                    save_credentials(&creds)?;
                    clear_pending_login();
                    eprintln!("Signed in to Sp00ky Cloud.");
                    return Ok(creds);
                }
                LoginPoll::Expired => {
                    clear_pending_login();
                    // Starts a fresh one and stops with its link.
                    return finish_sign_in_unattended();
                }
                LoginPoll::Pending if std::time::Instant::now() >= deadline => break,
                LoginPoll::Pending => thread::sleep(Duration::from_secs(p.interval)),
            }
        }
    }
    bail!(
        "Not signed in to Sp00ky Cloud yet. Give the user this link to sign in with GitHub: {} \
         (code {}). Then run the same command again: it picks the sign-in up.",
        p.url,
        p.user_code
    )
}

// ---------------------------------------------------------------------------
// Cloud HTTP Client
// ---------------------------------------------------------------------------

pub(crate) struct CloudClient {
    base_url: String,
    token: String,
    refresh_token: String,
    is_api_key: bool,
}

impl CloudClient {
    pub(crate) fn new(creds: &Credentials) -> Self {
        let is_api_key = creds.access_token.starts_with("spk_live_");
        Self {
            base_url: api_base_url(),
            token: creds.access_token.clone(),
            refresh_token: creds.refresh_token.clone(),
            is_api_key,
        }
    }

    fn auth_header(&self) -> String {
        if self.is_api_key {
            format!("ApiKey {}", self.token)
        } else {
            format!("Bearer {}", self.token)
        }
    }

    fn try_refresh(&mut self) -> Result<()> {
        let url = format!("{}/v1/auth/refresh", self.base_url);
        let body = serde_json::json!({ "refresh_token": self.refresh_token });
        let resp = ureq::post(&url)
            .set("Accept", "application/json")
            .send_json(body)
            .map_err(|e| anyhow::anyhow!("Token refresh failed: {}", e))?;
        let tokens: serde_json::Value = resp
            .into_json()
            .context("Failed to parse refresh response")?;
        let access = tokens["access_token"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("Missing access_token in refresh response"))?;
        let refresh = tokens["refresh_token"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("Missing refresh_token in refresh response"))?;
        self.token = access.to_string();
        self.refresh_token = refresh.to_string();
        save_credentials(&Credentials {
            access_token: self.token.clone(),
            refresh_token: self.refresh_token.clone(),
        })?;
        Ok(())
    }

    fn format_api_error(code: u16, resp: ureq::Response) -> String {
        let body = resp.into_string().unwrap_or_default();
        if body.contains("<!DOCTYPE") || body.contains("<html") {
            // HTML error page (e.g. Cloudflare 502/503)
            format!(
                "API unavailable (HTTP {}). The server may be restarting — try again in a moment.",
                code
            )
        } else if let Ok(json) = serde_json::from_str::<serde_json::Value>(&body) {
            let error_code = json["code"].as_str().unwrap_or("");
            let error_msg = json["error"].as_str().unwrap_or(&body);
            match error_code {
                "project_not_active" => {
                    "Project billing is not set up. Run `spky billing` or `spky deploy` to get started.".to_string()
                }
                "plan_limit" => {
                    format!("{}. Run `spky billing` to manage your plan.", error_msg)
                }
                "slug_taken" => {
                    "A project with this slug already exists — choose a different slug.".to_string()
                }
                // The control plane's own reason for a refusal ("a backup is running")
                // is the whole answer: no HTTP framing around it.
                "busy" | "forbidden" | "no_host" | "already_upgraded" | "plan_not_supported"
                | "no_running_deployment" | "move_active" | "no_active_move"
                    if !error_msg.is_empty() =>
                {
                    reason_sentence(error_msg)
                }
                // A preview that is gone cannot come back: the way on is a new one.
                "preview_expired" | "preview_deleted" if !error_msg.is_empty() => format!(
                    "{} Remove `slug:` from sp00ky.yml and run `spky deploy` again for a new preview.",
                    reason_sentence(error_msg)
                ),
                // The preview tier's refusals already say what to do next.
                code if (code.starts_with("preview_")
                    || code.starts_with("github_")
                    || matches!(
                        code,
                        "previews_disabled"
                            | "not_a_preview"
                            | "not_owner"
                            | "already_claimed"
                            | "claim_unavailable"
                            | "use_claim"
                    ))
                    && !error_msg.is_empty() =>
                {
                    reason_sentence(error_msg)
                }
                _ if !error_msg.is_empty() => {
                    format!("API error (HTTP {}): {}", code, error_msg)
                }
                _ => format!("API error (HTTP {}): {}", code, body),
            }
        } else {
            format!("API error (HTTP {}): {}", code, body)
        }
    }

    pub(crate) fn get(&mut self, path: &str) -> Result<ureq::Response> {
        let url = format!("{}{}", self.base_url, path);
        match ureq::get(&url)
            .set("Authorization", &self.auth_header())
            .set("Accept", "application/json")
            .timeout(Duration::from_secs(60))
            .call()
        {
            Ok(resp) => Ok(resp),
            Err(ureq::Error::Status(401, _)) if !self.is_api_key => {
                self.try_refresh().map_err(|_| {
                    anyhow::anyhow!("Session expired. Run `spky login` to re-authenticate.")
                })?;
                match ureq::get(&url)
                    .set("Authorization", &self.auth_header())
                    .set("Accept", "application/json")
                    .timeout(Duration::from_secs(60))
                    .call()
                {
                    Ok(resp) => Ok(resp),
                    Err(ureq::Error::Status(401, _)) => {
                        bail!("Session expired. Run `spky login` to re-authenticate.")
                    }
                    Err(ureq::Error::Status(code, resp)) => {
                        bail!("{}", Self::format_api_error(code, resp))
                    }
                    Err(ureq::Error::Transport(t)) => {
                        bail!("Failed to connect to Sp00ky Cloud API: {}", t)
                    }
                }
            }
            Err(ureq::Error::Status(code, resp)) => {
                bail!("{}", Self::format_api_error(code, resp))
            }
            Err(ureq::Error::Transport(t)) => {
                bail!("Failed to connect to Sp00ky Cloud API: {}", t)
            }
        }
    }

    pub(crate) fn post(&mut self, path: &str, body: &serde_json::Value) -> Result<ureq::Response> {
        let url = format!("{}{}", self.base_url, path);
        match ureq::post(&url)
            .set("Authorization", &self.auth_header())
            .set("Accept", "application/json")
            .timeout(Duration::from_secs(60))
            .send_json(body.clone())
        {
            Ok(resp) => Ok(resp),
            Err(ureq::Error::Status(401, _)) if !self.is_api_key => {
                self.try_refresh().map_err(|_| {
                    anyhow::anyhow!("Session expired. Run `spky login` to re-authenticate.")
                })?;
                match ureq::post(&url)
                    .set("Authorization", &self.auth_header())
                    .set("Accept", "application/json")
                    .timeout(Duration::from_secs(60))
                    .send_json(body.clone())
                {
                    Ok(resp) => Ok(resp),
                    Err(ureq::Error::Status(401, _)) => {
                        bail!("Session expired. Run `spky login` to re-authenticate.")
                    }
                    Err(ureq::Error::Status(code, resp)) => {
                        bail!("{}", Self::format_api_error(code, resp))
                    }
                    Err(ureq::Error::Transport(t)) => {
                        bail!("Failed to connect to Sp00ky Cloud API: {}", t)
                    }
                }
            }
            Err(ureq::Error::Status(code, resp)) => {
                bail!("{}", Self::format_api_error(code, resp))
            }
            Err(ureq::Error::Transport(t)) => {
                bail!("Failed to connect to Sp00ky Cloud API: {}", t)
            }
        }
    }

    pub(crate) fn delete(&mut self, path: &str) -> Result<ureq::Response> {
        let url = format!("{}{}", self.base_url, path);
        match ureq::delete(&url)
            .set("Authorization", &self.auth_header())
            .set("Accept", "application/json")
            .call()
        {
            Ok(resp) => Ok(resp),
            Err(ureq::Error::Status(401, _)) if !self.is_api_key => {
                self.try_refresh().map_err(|_| {
                    anyhow::anyhow!("Session expired. Run `spky login` to re-authenticate.")
                })?;
                match ureq::delete(&url)
                    .set("Authorization", &self.auth_header())
                    .set("Accept", "application/json")
                    .call()
                {
                    Ok(resp) => Ok(resp),
                    Err(ureq::Error::Status(401, _)) => {
                        bail!("Session expired. Run `spky login` to re-authenticate.")
                    }
                    Err(ureq::Error::Status(code, resp)) => {
                        bail!("{}", Self::format_api_error(code, resp))
                    }
                    Err(ureq::Error::Transport(t)) => {
                        bail!("Failed to connect to Sp00ky Cloud API: {}", t)
                    }
                }
            }
            Err(ureq::Error::Status(code, resp)) => {
                bail!("{}", Self::format_api_error(code, resp))
            }
            Err(ureq::Error::Transport(t)) => {
                bail!("Failed to connect to Sp00ky Cloud API: {}", t)
            }
        }
    }
    fn put(&mut self, path: &str, body: &serde_json::Value) -> Result<ureq::Response> {
        let url = format!("{}{}", self.base_url, path);
        match ureq::request("PUT", &url)
            .set("Authorization", &self.auth_header())
            .set("Accept", "application/json")
            .send_json(body.clone())
        {
            Ok(resp) => Ok(resp),
            Err(ureq::Error::Status(401, _)) if !self.is_api_key => {
                self.try_refresh().map_err(|_| {
                    anyhow::anyhow!("Session expired. Run `spky login` to re-authenticate.")
                })?;
                match ureq::request("PUT", &url)
                    .set("Authorization", &self.auth_header())
                    .set("Accept", "application/json")
                    .send_json(body.clone())
                {
                    Ok(resp) => Ok(resp),
                    Err(ureq::Error::Status(401, _)) => {
                        bail!("Session expired. Run `spky login` to re-authenticate.")
                    }
                    Err(ureq::Error::Status(code, resp)) => {
                        bail!("{}", Self::format_api_error(code, resp))
                    }
                    Err(ureq::Error::Transport(t)) => {
                        bail!("Failed to connect to Sp00ky Cloud API: {}", t)
                    }
                }
            }
            Err(ureq::Error::Status(code, resp)) => {
                bail!("{}", Self::format_api_error(code, resp))
            }
            Err(ureq::Error::Transport(t)) => {
                bail!("Failed to connect to Sp00ky Cloud API: {}", t)
            }
        }
    }

    fn patch(&mut self, path: &str, body: &serde_json::Value) -> Result<ureq::Response> {
        let url = format!("{}{}", self.base_url, path);
        match ureq::request("PATCH", &url)
            .set("Authorization", &self.auth_header())
            .set("Accept", "application/json")
            .send_json(body.clone())
        {
            Ok(resp) => Ok(resp),
            Err(ureq::Error::Status(401, _)) if !self.is_api_key => {
                self.try_refresh().map_err(|_| {
                    anyhow::anyhow!("Session expired. Run `spky login` to re-authenticate.")
                })?;
                match ureq::request("PATCH", &url)
                    .set("Authorization", &self.auth_header())
                    .set("Accept", "application/json")
                    .send_json(body.clone())
                {
                    Ok(resp) => Ok(resp),
                    Err(ureq::Error::Status(401, _)) => {
                        bail!("Session expired. Run `spky login` to re-authenticate.")
                    }
                    Err(ureq::Error::Status(code, resp)) => {
                        bail!("{}", Self::format_api_error(code, resp))
                    }
                    Err(ureq::Error::Transport(t)) => {
                        bail!("Failed to connect to Sp00ky Cloud API: {}", t)
                    }
                }
            }
            Err(ureq::Error::Status(code, resp)) => {
                bail!("{}", Self::format_api_error(code, resp))
            }
            Err(ureq::Error::Transport(t)) => {
                bail!("Failed to connect to Sp00ky Cloud API: {}", t)
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Project slug resolution
// ---------------------------------------------------------------------------

fn resolve_project_slug() -> Result<String> {
    // 1. Environment variable, 2. sp00ky.yml
    if let Some(slug) = project_slug_here() {
        return Ok(slug);
    }

    // 3. Prompt
    let slug = inquire::Text::new("Project slug:")
        .with_help_message("The slug you used when creating the cloud project")
        .prompt()
        .context("Failed to read project slug")?;

    Ok(slug)
}

/// The project this command runs for without asking: `SP00KY_CLOUD_PROJECT`,
/// else the slug in ./sp00ky.yml.
fn project_slug_here() -> Option<String> {
    if let Ok(slug) = std::env::var("SP00KY_CLOUD_PROJECT") {
        return Some(slug);
    }
    let config_path = std::env::current_dir().ok()?.join("sp00ky.yml");
    if !config_path.exists() {
        return None;
    }
    backend::load_config(&config_path).slug
}

// ---------------------------------------------------------------------------
// Flow helpers — composable building blocks for guided CLI flows
// ---------------------------------------------------------------------------

/// Whether there is a person to talk to. `--yes` says there is not, even on a
/// terminal: the guided flows below lead into project pickers, passphrase
/// prompts and browser logins that no flag can answer, and each already has an
/// unattended branch that fails with the exact command or env var to use
/// instead. Without this an agent on a pseudo-terminal walked into a picker and
/// hung there.
fn is_interactive() -> bool {
    std::io::stdin().is_terminal() && !crate::ui::assume_yes()
}

/// Fetch a project by slug. Returns None if not found.
fn fetch_project(client: &mut CloudClient, slug: &str) -> Result<Option<serde_json::Value>> {
    let projects = fetch_project_list(client)?;
    Ok(projects
        .into_iter()
        .find(|p| p["slug"].as_str() == Some(slug)))
}

/// Extract the project UUID from a project JSON value.
/// Falls back to slug if id is missing (shouldn't happen).
fn project_id(project: &serde_json::Value) -> String {
    project["id"]
        .as_str()
        .unwrap_or(project["slug"].as_str().unwrap_or("unknown"))
        .to_string()
}

/// Resolve the project slug and look up its UUID.
/// Used by standalone commands (status, logs, scale, destroy).
fn resolve_project_id(client: &mut CloudClient) -> Result<(String, String)> {
    let slug = resolve_project_slug()?;
    let project = fetch_project(client, &slug)?
        .ok_or_else(|| anyhow::anyhow!("Project '{}' not found.", slug))?;
    let pid = project_id(&project);
    Ok((slug, pid))
}

/// List all projects for the authenticated user.
fn fetch_project_list(client: &mut CloudClient) -> Result<Vec<serde_json::Value>> {
    let resp = client.get("/v1/projects")?;
    let projects: Vec<serde_json::Value> = resp.into_json().context("Failed to parse projects")?;
    Ok(projects)
}

/// Ensure the user is logged in. In interactive mode, offers to log in inline.
fn ensure_login() -> Result<Credentials> {
    if let Some(creds) = load_credentials() {
        return Ok(creds);
    }

    if !is_interactive() {
        return finish_sign_in_unattended();
    }

    println!("You're not logged in to Sp00ky Cloud.");
    let do_login = crate::ui::prefer("Log in now?", true)?;

    if !do_login {
        bail!("Login required. Run `spky login` to authenticate.");
    }

    login()?;

    load_credentials().ok_or_else(|| anyhow::anyhow!("Login succeeded but credentials not found."))
}

/// Ensure a cloud project exists and return (slug, project_json).
/// In interactive mode, guides the user through project selection or creation.
fn ensure_project(client: &mut CloudClient) -> Result<(String, serde_json::Value)> {
    // 1. Try configured slug (env var or sp00ky.yml)
    if let Ok(slug) = std::env::var("SP00KY_CLOUD_PROJECT") {
        if let Some(project) = fetch_project(client, &slug)? {
            return Ok((slug, project));
        }
        bail!("Project '{}' not found (from SP00KY_CLOUD_PROJECT).", slug);
    }

    if let Ok(cwd) = std::env::current_dir() {
        let config_path = cwd.join("sp00ky.yml");
        if config_path.exists() {
            let config = backend::load_config(&config_path);
            if let Some(slug) = config.slug {
                if let Some(project) = fetch_project(client, &slug)? {
                    return Ok((slug, project));
                }
                // Slug is configured but project doesn't exist — fall through to create
                if !is_interactive() {
                    bail!(
                        "Project '{}' not found. Run `spky project create --slug {}` first.",
                        slug,
                        slug
                    );
                }
                println!(
                    "Project '{}' (from sp00ky.yml) not found in Sp00ky Cloud.",
                    slug
                );
                let do_create = crate::ui::prefer(&format!("Create project '{}'?", slug), true)?;
                if do_create {
                    return create_project_inline(client, Some(slug));
                }
                bail!("Project required. Run `spky project create` to create one.");
            }
        }
    }

    // 2. No slug configured — check existing projects
    if !is_interactive() {
        bail!("No project configured. Set SP00KY_CLOUD_PROJECT or add `slug` to sp00ky.yml.");
    }

    let projects = fetch_project_list(client)?;
    let active_projects: Vec<&serde_json::Value> = projects
        .iter()
        .filter(|p| p["status"].as_str() != Some("destroyed"))
        .collect();

    if active_projects.is_empty() {
        println!("No cloud projects found.");
        let do_create = crate::ui::prefer("Create a new project?", true)?;
        if do_create {
            return create_project_inline(client, None);
        }
        bail!("Project required. Run `spky project create` to create one.");
    }

    if active_projects.len() == 1 {
        let slug = active_projects[0]["slug"]
            .as_str()
            .context("Missing slug in project")?
            .to_string();
        let status = active_projects[0]["status"].as_str().unwrap_or("unknown");
        println!("Found project '{}' ({}).", slug, status);
        return Ok((slug, active_projects[0].clone()));
    }

    // Multiple projects — let user pick
    let slugs: Vec<String> = active_projects
        .iter()
        .map(|p| {
            format!(
                "{} ({})",
                p["slug"].as_str().unwrap_or("?"),
                p["status"].as_str().unwrap_or("?")
            )
        })
        .collect();

    let selection = inquire::Select::new("Select a project:", slugs)
        .prompt()
        .context("Failed to read selection")?;

    // Extract slug from "slug (status)" format
    let slug = selection.split(' ').next().unwrap_or("").to_string();
    let project = fetch_project(client, &slug)?.context("Selected project not found")?;
    Ok((slug, project))
}

/// The slug the project is configured with: `SP00KY_CLOUD_PROJECT`, else
/// `slug:` in ./sp00ky.yml.
fn configured_slug() -> Option<String> {
    if let Ok(slug) = std::env::var("SP00KY_CLOUD_PROJECT") {
        if !slug.is_empty() {
            return Some(slug);
        }
    }
    let path = std::env::current_dir().ok()?.join("sp00ky.yml");
    if !path.exists() {
        return None;
    }
    backend::load_config(&path).slug
}

/// `spky deploy`'s project: the configured one, or, with no one to ask and
/// none configured, a new free preview. That is an agent's first deploy: no
/// card, no picker, the slug written back to sp00ky.yml. CI keeps the old
/// refusal, since a preview made there would surprise whoever reads the bill.
fn ensure_deploy_project(client: &mut CloudClient) -> Result<(String, serde_json::Value)> {
    if configured_slug().is_none() && !is_interactive() && std::env::var_os("CI").is_none() {
        return create_preview(client);
    }
    ensure_project(client)
}

/// How long a preview is live after its first deploy, and asleep after that,
/// as the control plane runs them (docs/22 in spooky-cloud).
const PREVIEW_TERMS: &str =
    "live for 2 hours from its first deploy, then asleep for 7 days, then deleted; `spky claim` keeps it";

/// Create a free preview (`POST /v1/projects {"plan":"preview"}`; the control
/// plane picks the slug) and point ./sp00ky.yml at it.
fn create_preview(client: &mut CloudClient) -> Result<(String, serde_json::Value)> {
    println!("Creating a free preview (signed in with GitHub, no card)...");
    let resp = client.post("/v1/projects", &serde_json::json!({ "plan": "preview" }))?;
    let project: serde_json::Value = resp.into_json().context("Failed to parse response")?;
    let slug = project["slug"]
        .as_str()
        .context("Missing slug in the new preview")?
        .to_string();
    let config_path = std::env::current_dir()?.join("sp00ky.yml");
    if config_path.exists() {
        write_config_slug(&config_path, &slug)?;
        println!("  Preview '{}' created and saved as `slug: {}` in sp00ky.yml.", slug, slug);
    } else {
        println!("  Preview '{}' created.", slug);
    }
    println!("  It is {}.", PREVIEW_TERMS);
    Ok((slug, project))
}

/// Point sp00ky.yml at `slug`, keeping the rest of the file as it is.
fn write_config_slug(path: &std::path::Path, slug: &str) -> Result<()> {
    let raw = fs::read_to_string(path)
        .with_context(|| format!("Failed to read {}", path.display()))?;
    fs::write(path, with_config_slug(&raw, slug))
        .with_context(|| format!("Failed to write {}", path.display()))
}

/// `raw` with its top-level `slug:` set to `slug`: an existing line is
/// replaced, else one goes in after the leading comments (the schema hint).
fn with_config_slug(raw: &str, slug: &str) -> String {
    let line = format!("slug: {slug}\n");
    let mut lines: Vec<String> = raw.split_inclusive('\n').map(str::to_string).collect();
    if let Some(i) = lines.iter().position(|l| l.starts_with("slug:")) {
        lines[i] = line;
    } else {
        let at = lines
            .iter()
            .position(|l| {
                let t = l.trim();
                !t.is_empty() && !t.starts_with('#')
            })
            .unwrap_or(lines.len());
        if at == lines.len() {
            if let Some(last) = lines.last_mut().filter(|l| !l.ends_with('\n')) {
                last.push('\n');
            }
        }
        lines.insert(at, line);
    }
    lines.concat()
}

/// The plans a new project can be created on, in prompt order. A free preview
/// comes first: no card, claimable later. Pay as you go runs on Cloudflare;
/// pro runs on VMs. Starter takes no new projects for now.
const PLAN_CHOICES: [(&str, &str); 3] = [
    ("Free preview: 2 hours, no card, keep it later with `spky claim`", "preview"),
    ("Pay as you go: Cloudflare, base fee includes usage (recommended)", "payg"),
    ("Pro: VMs", "pro"),
];

/// Ask which plan a new project runs on; pay as you go without a terminal.
/// A preview's slug is generated, so it is not offered for a chosen slug.
fn prompt_new_project_plan(allow_preview: bool) -> Result<String> {
    if !is_interactive() {
        return Ok("payg".to_string());
    }
    let labels: Vec<&str> = PLAN_CHOICES
        .iter()
        .filter(|(_, plan)| allow_preview || *plan != "preview")
        .map(|(label, _)| *label)
        .collect();
    let picked = inquire::Select::new("Select a plan:", labels)
        .prompt()
        .context("Failed to select plan")?;
    Ok(PLAN_CHOICES
        .iter()
        .find(|(label, _)| *label == picked)
        .map(|(_, plan)| plan.to_string())
        .unwrap_or_else(|| "payg".to_string()))
}

/// The platform a plan deploys to, as the control plane derives it.
fn platform_for_plan(plan: &str) -> &'static str {
    match plan {
        "payg" | "free" | "preview" => "cloudflare",
        _ => "hetzner",
    }
}

/// Whether a project signs in to SurrealDB with the namespace login the
/// control plane keeps on the shared free-plan database (or its own external
/// one), instead of root on a database the cloud runs for it. Pay as you go
/// gets its own database, like the VM plans.
fn uses_shared_db_login(project: &serde_json::Value) -> bool {
    let plan = project["plan"].as_str().unwrap_or("");
    !has_own_cloud_db(plan) && (plan == "free" || project["platform"].as_str() == Some("cloudflare"))
}

/// Whether a Cloudflare plan gets a SurrealDB of its own (at `{slug}-db`, root
/// login), rather than a namespace on the retired free plan's shared one. A
/// preview has its own XS database, so its app must not be built against the
/// shared host.
fn has_own_cloud_db(plan: &str) -> bool {
    matches!(plan, "payg" | "preview")
}

/// Create a project inline and return (slug, project_json).
/// Retries with a different slug if the chosen one is already taken.
fn create_project_inline(
    client: &mut CloudClient,
    slug: Option<String>,
) -> Result<(String, serde_json::Value)> {
    // The plan first: a preview's slug is generated, so it is never asked for.
    let plan = prompt_new_project_plan(slug.is_none())?;
    if plan == "preview" {
        return create_preview(client);
    }

    let mut slug = match slug {
        Some(s) => s,
        None => inquire::Text::new("Project slug:")
            .with_help_message("Lowercase letters, numbers, and hyphens (e.g. my-app)")
            .prompt()
            .context("Failed to read slug")?,
    };

    loop {
        match client.post(
            "/v1/projects",
            &serde_json::json!({ "slug": slug, "plan": plan }),
        ) {
            Ok(resp) => {
                let project: serde_json::Value =
                    resp.into_json().context("Failed to parse response")?;

                println!();
                println!("  Project created!");
                println!("  Slug:   {}", project["slug"].as_str().unwrap_or(&slug));
                println!("  Plan:   {}", project["plan"].as_str().unwrap_or(&plan));
                println!(
                    "  Status: {}",
                    project["status"].as_str().unwrap_or("pending_payment")
                );

                return Ok((slug, project));
            }
            Err(err) => {
                let msg = err.to_string();
                // Catch slug conflicts: 409 "slug already exists" (new backend)
                // or 500 "failed to create project" (old backend — likely unique constraint)
                let is_slug_conflict = msg.contains("already exists")
                    || msg.contains("slug already")
                    || msg.contains("failed to create project");
                if is_slug_conflict {
                    if !is_interactive() {
                        bail!(
                            "Slug '{}' is likely already taken. Choose a different slug.",
                            slug
                        );
                    }
                    println!(
                        "  Slug '{}' is likely already taken. Try a different one.",
                        slug
                    );
                    slug = inquire::Text::new("Project slug:")
                        .with_help_message("Lowercase letters, numbers, and hyphens (e.g. my-app)")
                        .prompt()
                        .context("Failed to read slug")?;
                    continue;
                }
                return Err(err);
            }
        }
    }
}

/// Ensure the project has active billing. Offers to set up billing inline if interactive.
fn ensure_billing_active(
    client: &mut CloudClient,
    slug: &str,
    project: &serde_json::Value,
) -> Result<()> {
    let status = project["status"].as_str().unwrap_or("unknown");

    match status {
        "active" => Ok(()),
        "pending_payment" => {
            if !is_interactive() {
                bail!(
                    "Project '{}' requires billing setup. Run `spky billing` first.",
                    slug
                );
            }

            println!();
            println!("  Billing is not set up for '{}'.", slug);
            let do_billing = crate::ui::prefer("Set up billing now?", true)?;

            if !do_billing {
                bail!("Billing required before deploying. Run `spky billing` when ready.");
            }

            wait_for_billing(client, slug)
        }
        "suspended" => {
            bail!(
                "Project '{}' is suspended due to a billing issue. Run `spky billing` to resolve.",
                slug
            );
        }
        "destroyed" => {
            bail!("Project '{}' has been destroyed.", slug);
        }
        _ => {
            bail!("Project '{}' has unexpected status: {}", slug, status);
        }
    }
}

/// Open Stripe checkout and poll until payment completes.
fn wait_for_billing(client: &mut CloudClient, slug: &str) -> Result<()> {
    // The plan follows the project's hosting: a pay-as-you-go (Cloudflare)
    // project pays for that plan, monthly; a VM project pays for Pro. Starter
    // is closed (the API answers `plan_closed`), so even a project created on
    // it checks out as Pro. Crossing between the two hostings is refused by
    // the API.
    let current_plan = fetch_project(client, slug)?
        .and_then(|p| p["plan"].as_str().map(|s| s.to_string()))
        .unwrap_or_else(|| "payg".to_string());
    if current_plan == "free" {
        bail!(
            "Project '{}' is on the retired free plan, which cannot move to a paid plan yet. \
             Create a new project with `spky project create`.",
            slug
        );
    }
    let payg = current_plan == "payg";
    let plan = if payg { "payg" } else { "pro" };

    // Billing interval selection (pay as you go bills monthly)
    let interval = if payg {
        "monthly"
    } else if is_interactive() {
        let intervals = vec!["Monthly", "Yearly"];
        let selection = inquire::Select::new("Billing interval:", intervals)
            .prompt()
            .context("Failed to select billing interval")?;
        match selection {
            "Yearly" => "yearly",
            _ => "monthly",
        }
    } else {
        "monthly"
    };

    // Start checkout with plan and interval
    let resp = client.post(
        "/v1/billing/checkout",
        &serde_json::json!({
            "project_id": slug,
            "plan": plan,
            "billing_interval": interval,
        }),
    )?;
    let data: serde_json::Value = resp
        .into_json()
        .context("Failed to parse checkout response")?;
    let url = data["url"]
        .as_str()
        .context("No checkout URL in response")?;

    // Always print the link: an agent driving the CLI cannot see a browser
    // tab it opened, and a headless machine has no browser to open. The user
    // needs the URL to pay.
    println!("  Checkout: {}", url);
    println!("  Open that link to pay; the project activates as soon as Stripe confirms.");
    if std::io::stdout().is_terminal() {
        let _ = open::that(url);
    }
    println!("  Waiting for payment to complete... (press Ctrl+C to cancel)");

    // Poll project status every 3 seconds, timeout after 10 minutes
    let max_attempts = 200;
    for _ in 0..max_attempts {
        thread::sleep(Duration::from_secs(3));

        if let Some(project) = fetch_project(client, slug)? {
            let status = project["status"].as_str().unwrap_or("unknown");
            if status == "active" {
                println!("  Payment confirmed! Project '{}' is now active.", slug);
                return Ok(());
            }
        }
        print!(".");
    }

    bail!(
        "Timed out waiting for payment. If you completed checkout, it may take a moment to process.\n  Run `spky deploy` to try again."
    );
}

/// Poll deployment until SSP VMs match the target count.
fn poll_scale_completion(client: &mut CloudClient, pid: &str, target_ssp: u32) -> Result<()> {
    println!("  Waiting for scaling to complete...");

    let max_attempts = 100; // ~5 minutes at 3s intervals
    for _ in 0..max_attempts {
        thread::sleep(Duration::from_secs(3));

        let resp = client.get(&format!("/v1/projects/{}/deployment", pid));
        if let Ok(resp) = resp {
            let data: serde_json::Value = resp.into_json().unwrap_or_default();
            if let Some(vms) = data.get("vms").and_then(|v| v.as_array()) {
                let running_ssp = vms
                    .iter()
                    .filter(|vm| {
                        vm["role"].as_str() == Some("ssp")
                            && vm["status"].as_str() == Some("running")
                    })
                    .count() as u32;

                if running_ssp >= target_ssp {
                    println!(
                        "  Scaling complete! {} SSP instance(s) running.",
                        running_ssp
                    );
                    print_deployment_details(&data);
                    return Ok(());
                }
                print!("  SSP instances: {}/{}...\r", running_ssp, target_ssp);
            }
        }
    }

    println!();
    println!("  Scaling is still in progress. Run `spky status` to check.");
    Ok(())
}

// ---------------------------------------------------------------------------
// Command dispatch
// ---------------------------------------------------------------------------

/// Unified `env` group dispatch: the environment variables AND the vault that
/// encrypts them live under one command surface. Reuses the existing leaf
/// handlers unchanged; the `reset` subgroup maps onto the existing `vault`
/// passphrase-reset flows.
pub fn env_group(action: EnvCommands) -> Result<()> {
    match action {
        EnvCommands::Set {
            name,
            file,
            dev,
            prod,
        } => env_set(name, file, dev, prod),
        EnvCommands::List => env_list(),
        EnvCommands::Rm { name } => env_delete(name),
        EnvCommands::Pull { prod } => env_load(prod),
        EnvCommands::Import { file } => env_import(file),
        EnvCommands::Unlock => env_init(),
        EnvCommands::Passphrase => env_change_passphrase(),
        EnvCommands::ShareCi { disable, status } => env_ci_access(disable, status),
        EnvCommands::Reset { action } => vault(match action {
            EnvResetCommands::Request => CloudVaultCommands::RequestReset,
            EnvResetCommands::Approve { email } => CloudVaultCommands::ApproveReset { email },
            EnvResetCommands::Complete => CloudVaultCommands::CompleteReset,
            EnvResetCommands::List => CloudVaultCommands::ListResets,
        }),
    }
}

// ---------------------------------------------------------------------------
// Commands
// ---------------------------------------------------------------------------

pub fn login() -> Result<()> {
    println!("Initiating login...");
    let p = request_device_code(&api_base_url())?;

    println!();
    println!("  Your verification code is: {}", p.user_code);
    println!();
    println!("  Opening browser to: {}", p.url);
    println!("  (If the browser doesn't open, visit the URL manually)");
    println!();

    let _ = open::that(&p.url);

    loop {
        thread::sleep(Duration::from_secs(p.interval));
        match poll_device_code(&p)? {
            LoginPoll::Pending => {
                print!(".");
                use std::io::Write as _;
                let _ = std::io::stdout().flush();
            }
            LoginPoll::Expired => bail!("Device code expired. Please try again."),
            LoginPoll::Done(creds) => {
                save_credentials(&creds)?;
                // A sign-in another command started is moot now.
                clear_pending_login();
                println!();
                println!("Logged in successfully.");
                return Ok(());
            }
        }
    }
}

/// `spky claim`: keep a free preview. The control plane opens a Stripe
/// checkout for pay as you go; paying converts the preview in place (same
/// slug, URLs and data). Someone at a terminal gets the page opened and a wait
/// for the conversion; an agent gets the link to pass on.
pub fn claim(no_wait: bool) -> Result<()> {
    let creds = ensure_login()?;
    let mut client = CloudClient::new(&creds);
    let (slug, pid) = resolve_project_id(&mut client)?;
    let resp = client.post(&format!("/v1/projects/{}/claim", pid), &serde_json::json!({}))?;
    let body: serde_json::Value = resp.into_json().context("Failed to parse response")?;
    let url = body["checkout_url"]
        .as_str()
        .context("Missing checkout_url in the claim response")?;

    println!("Keep '{}' on pay as you go: same slug, URLs and data.", slug);
    println!("Checkout: {}", url);
    if no_wait || !is_interactive() {
        println!("Once paid, the preview turns into a pay-as-you-go project by itself.");
        return Ok(());
    }

    let _ = open::that(url);
    println!("Waiting for the payment (Ctrl-C stops waiting, not the claim)...");
    let deadline = std::time::Instant::now() + Duration::from_secs(30 * 60);
    while std::time::Instant::now() < deadline {
        thread::sleep(Duration::from_secs(3));
        if let Ok(Some(p)) = fetch_project(&mut client, &slug) {
            if p["plan"].as_str() == Some("payg") {
                println!("'{}' is yours now: pay as you go, same URLs and data.", slug);
                return Ok(());
            }
        }
    }
    bail!("No payment seen in 30 minutes. Run `spky claim` again for a new checkout link.")
}

pub fn logout() -> Result<()> {
    clear_credentials()?;
    clear_pending_login();
    println!("Logged out.");
    Ok(())
}

pub fn list() -> Result<()> {
    let creds = require_credentials()?;
    let mut client = CloudClient::new(&creds);

    let projects = fetch_project_list(&mut client)?;

    if projects.is_empty() {
        println!("No projects found.");
        return Ok(());
    }

    println!(
        "  {:<20} {:<12} {:<18} {}",
        "SLUG", "PLAN", "STATUS", "CREATED"
    );
    println!("  {}", "-".repeat(65));
    for p in &projects {
        println!(
            "  {:<20} {:<12} {:<18} {}",
            p["slug"].as_str().unwrap_or("-"),
            p["plan"].as_str().unwrap_or("-"),
            p["status"].as_str().unwrap_or("-"),
            p["created_at"]
                .as_str()
                .unwrap_or("-")
                .get(..10)
                .unwrap_or("-"),
        );
    }

    Ok(())
}

pub fn create(slug: Option<String>, plan: String) -> Result<()> {
    let creds = require_credentials()?;
    let mut client = CloudClient::new(&creds);

    if plan == "preview" {
        if slug.is_some() {
            bail!("A preview's slug is generated: leave out --slug.");
        }
        create_preview(&mut client)?;
        println!();
        println!("  Next: `spky deploy` (the 2 hours start with the first deploy).");
        return Ok(());
    }

    let slug = match slug {
        Some(s) => s,
        None => inquire::Text::new("Project slug:")
            .with_help_message("Lowercase letters, numbers, and hyphens (e.g. my-app)")
            .prompt()
            .context("Failed to read slug")?,
    };

    let resp = client.post(
        "/v1/projects",
        &serde_json::json!({ "slug": slug, "plan": plan }),
    )?;

    let project: serde_json::Value = resp.into_json().context("Failed to parse response")?;

    println!();
    println!("  Project created!");
    println!("  Slug:   {}", project["slug"].as_str().unwrap_or(&slug));
    println!("  Plan:   {}", project["plan"].as_str().unwrap_or(&plan));
    println!(
        "  Status: {}",
        project["status"].as_str().unwrap_or("pending_payment")
    );

    if is_interactive() {
        println!();
        let setup_billing = crate::ui::prefer("Set up billing now?", true)?;
        if setup_billing {
            wait_for_billing(&mut client, &slug)?;
            println!();
            println!("  Project is active! Run `spky deploy` to deploy.");
        } else {
            println!();
            println!("  Next: Run `spky billing` to set up payment,");
            println!("        then `spky deploy` to deploy.");
        }
    } else {
        println!();
        println!("  Next: Run `spky billing` to set up payment,");
        println!("        then `spky deploy` to deploy.");
    }

    Ok(())
}

/// Load vault env vars for deploy via the API. Returns "KEY=VAL" strings.
fn load_vault_envs_for_deploy(client: &mut CloudClient, pid: &str, prod: bool) -> Vec<String> {
    let derived_key = match get_derived_key(client) {
        Ok(dk) => dk,
        Err(e) => {
            eprintln!(
                "  Warning: Could not load vault passphrase: {}. Skipping vault env vars.",
                e
            );
            return Vec::new();
        }
    };
    let environment = if prod { "production" } else { "development" };
    let resp = match client.post(
        &format!("/v1/projects/{}/envs/load", pid),
        &serde_json::json!({ "derived_key": derived_key, "environment": environment }),
    ) {
        Ok(r) => r,
        Err(e) => {
            eprintln!("  Warning: Could not load vault env vars: {}. Skipping.", e);
            return Vec::new();
        }
    };
    let data: serde_json::Value = match resp.into_json() {
        Ok(d) => d,
        Err(_) => return Vec::new(),
    };
    let mut result = Vec::new();
    if let Some(vars) = data["variables"].as_object() {
        for (key, value) in vars {
            if let Some(val) = value.as_str() {
                result.push(format!("{}={}", key, val));
            }
        }
    }
    result
}

/// Load the decrypted vault vars for an environment into a key→value map.
fn load_vault_map_for_deploy(
    client: &mut CloudClient,
    pid: &str,
    prod: bool,
) -> std::collections::HashMap<String, String> {
    load_vault_envs_for_deploy(client, pid, prod)
        .into_iter()
        .filter_map(|e| e.split_once('=').map(|(k, v)| (k.to_string(), v.to_string())))
        .collect()
}

/// Resolve a `SecretValue` (literal or `{ vault: KEY }`) against a loaded vault
/// map. Errors when a referenced vault key is absent.
fn resolve_secret_value(
    value: &backend::SecretValue,
    vault: &std::collections::HashMap<String, String>,
) -> Result<String> {
    match value {
        backend::SecretValue::Literal(s) => Ok(s.clone()),
        backend::SecretValue::Vault { vault: key } => vault.get(key).cloned().ok_or_else(|| {
            anyhow::anyhow!(
                "SurrealDB credential references vault key '{key}', which is not present in the vault (set it with `spky env set {key} ...`, and enable CI access if deploying on push)"
            )
        }),
    }
}

/// Resolve a single EnvSource into "KEY=VAL" strings for cloud deploy.
fn resolve_deploy_env_source(
    source: &backend::EnvSource,
    config_dir: &std::path::Path,
    client: &mut CloudClient,
    pid: &str,
) -> Vec<String> {
    match source {
        backend::EnvSource::Str(s) if s == "vault" => load_vault_envs_for_deploy(client, pid, true),
        backend::EnvSource::Vault(whitelist) => {
            let all = load_vault_envs_for_deploy(client, pid, true);
            all.into_iter()
                .filter(|entry| {
                    entry
                        .split_once('=')
                        .map(|(k, _)| whitelist.iter().any(|w| w == k))
                        .unwrap_or(false)
                })
                .collect()
        }
        backend::EnvSource::Str(file_path) => {
            let path = config_dir.join(file_path);
            let envs = crate::dev::load_dotenv_file(&path);
            if !envs.is_empty() {
                println!("  Loaded env-file: {}", path.display());
            }
            envs.into_iter()
                .map(|(k, v)| format!("{}={}", k, v))
                .collect()
        }
        backend::EnvSource::Map(map) => map
            .iter()
            .map(|(k, v)| {
                let val = match v {
                    serde_yaml::Value::String(s) => s.clone(),
                    serde_yaml::Value::Number(n) => n.to_string(),
                    serde_yaml::Value::Bool(b) => b.to_string(),
                    other => serde_yaml::to_string(other)
                        .unwrap_or_default()
                        .trim()
                        .to_string(),
                };
                format!("{}={}", k, val)
            })
            .collect(),
        // Scoped list item ({ dev, cloud }): a deploy resolves the cloud side.
        backend::EnvSource::PerEnvironment { cloud, .. } => match cloud {
            Some(entry) => resolve_deploy_env_entry(entry, config_dir, client, pid),
            None => Vec::new(),
        },
    }
}

/// Resolve an EnvEntry (single source or list) for deploy.
fn resolve_deploy_env_entry(
    entry: &backend::EnvEntry,
    config_dir: &std::path::Path,
    client: &mut CloudClient,
    pid: &str,
) -> Vec<String> {
    match entry {
        backend::EnvEntry::Source(source) => {
            resolve_deploy_env_source(source, config_dir, client, pid)
        }
        backend::EnvEntry::List(sources) => {
            let mut merged = std::collections::BTreeMap::new();
            for source in sources {
                for entry in resolve_deploy_env_source(source, config_dir, client, pid) {
                    if let Some((k, v)) = entry.split_once('=') {
                        merged.insert(k.to_string(), v.to_string());
                    }
                }
            }
            merged
                .into_iter()
                .map(|(k, v)| format!("{}={}", k, v))
                .collect()
        }
    }
}

/// Split the host out of an `http://host:port` (or `host:port`) endpoint.
fn endpoint_host(endpoint: &str) -> &str {
    endpoint
        .split_once("://")
        .map(|(_, rest)| rest)
        .unwrap_or(endpoint)
        .split([':', '/'])
        .next()
        .unwrap_or("")
}

/// A host is a *stable* address we can safely bake into the DB schema if it's
/// not empty and not an ephemeral Docker bridge IP. Non-IP hostnames (DNS
/// aliases like `scheduler`) and Firecracker `10.x` addresses are stable;
/// any other dotted-quad IPv4 (e.g. a `172.x` Docker bridge IP) is not.
fn is_stable_endpoint_host(host: &str) -> bool {
    if host.is_empty() {
        return false;
    }
    let is_ipv4 = host.split('.').count() == 4 && host.split('.').all(|o| o.parse::<u8>().is_ok());
    !is_ipv4 || host.starts_with("10.")
}

/// The stable per-deployment DNS alias for the remote-function entry point in
/// Docker mode. Mirrors `roleAliasFor` in spooky-cloud: the scheduler (cluster)
/// is reachable as `scheduler:9667`, the single SSP (singlenode) as `ssp-0:8667`.
fn docker_alias_endpoint(mode: &backend::DeployMode) -> String {
    if *mode == backend::DeployMode::Cluster {
        "http://scheduler:9667".to_string()
    } else {
        "http://ssp-0:8667".to_string()
    }
}

/// Derive the **stable** internal endpoint that SurrealDB's remote functions
/// (`fn::query::register` → `/view/register`, the `/spooky` API → `/info/text`,
/// `fn::job::kill` / `fn::job::retry`) call via `http::get` / `http::post`.
///
/// This value is baked into the database schema at deploy time (as the
/// `$sp00ky_endpoint` param and inlined into each function body), so it MUST NOT
/// be an ephemeral container IP. On Docker the scheduler/SSP get a fresh bridge
/// IP on every redeploy; a baked IP goes stale the moment a container is
/// recreated, and SurrealDB then hangs on a dead address — SurrealQL `http::`
/// calls have no timeout — which stalls every live-query registration and wedges
/// the app on "Loading database…". (Firecracker is unaffected: its scheduler has
/// a deterministic, stable `.20` address.)
///
/// Resolution order:
///   1. A canonical endpoint supplied by the control plane (`fn_endpoint`, or
///      `scheduler_url`), as long as its host is stable.
///   2. Firecracker (internal IPs in the `10.x` range): reuse the scheduler's
///      own stable IP, or derive the deterministic `.20` from the subnet.
///   3. Docker (any other IP family): the per-deployment DNS alias, which
///      Docker's embedded DNS resolves to the live container regardless of IP
///      churn — exactly what backends already use (`SPKY_SCHEDULER_URL`).
fn derive_fn_endpoint(
    mode: &backend::DeployMode,
    deployment_status: &serde_json::Value,
) -> Option<String> {
    // 1. Trust a canonical endpoint from the control plane when its host is
    //    stable; if the server still handed us a raw Docker IP, fall through to
    //    derive the alias ourselves so an old control plane can't reintroduce
    //    the stale-IP bug.
    for key in ["fn_endpoint", "scheduler_url"] {
        if let Some(ep) = deployment_status[key].as_str() {
            if is_stable_endpoint_host(endpoint_host(ep)) {
                return Some(ep.to_string());
            }
        }
    }

    let vms = deployment_status["vms"].as_array()?;
    let ip_for = |role: &str| {
        vms.iter()
            .find(|v| v["role"].as_str() == Some(role))
            .and_then(|v| v["internal_ip"].as_str())
    };
    let sched_ip = ip_for("scheduler");
    let any_ip = sched_ip
        .or_else(|| ip_for("surrealdb"))
        .or_else(|| ip_for("ssp"));

    let subnet_of = |ip: &str| -> Option<String> {
        let p: Vec<&str> = ip.split('.').collect();
        (p.len() == 4).then(|| format!("{}.{}.{}", p[0], p[1], p[2]))
    };

    // 2. Firecracker — stable deterministic addressing.
    if any_ip.map(|ip| ip.starts_with("10.")).unwrap_or(false) {
        if *mode == backend::DeployMode::Cluster {
            if let Some(ip) = sched_ip {
                return Some(format!("http://{}:9667", ip));
            }
            return Some(format!("http://{}.20:9667", subnet_of(any_ip?)?));
        }
        // singlenode: the single SSP at its deterministic suffix.
        return Some(format!("http://{}.10:8667", subnet_of(any_ip?)?));
    }

    // 3. Docker — never a raw IP; use the stable per-deployment DNS alias.
    //    (Reached whenever we have VM rows but no Firecracker `10.x` IP.)
    any_ip?;
    Some(docker_alias_endpoint(mode))
}

/// Probe SurrealDB's `/spooky` custom API — the same `http::get`-to-scheduler
/// path that `fn::query::register` exercises — to confirm the data plane
/// actually responds. A timeout here means SurrealDB can't reach the scheduler
/// (e.g. a stale baked endpoint), which is exactly what wedges the app on
/// "Loading database…". Retries briefly to let a just-provisioned scheduler
/// finish coming up. Returns `Ok` on the first `200`.
fn verify_data_plane(db_url: &str, ns: &str, db: &str) -> Result<(), String> {
    let url = format!("{}/api/{}/{}/spooky", db_url.trim_end_matches('/'), ns, db);
    let mut last = "no response".to_string();
    for attempt in 0..5 {
        if attempt > 0 {
            thread::sleep(Duration::from_secs(2));
        }
        match ureq::get(&url).timeout(Duration::from_secs(4)).call() {
            Ok(resp) if resp.status() == 200 => return Ok(()),
            Ok(resp) => last = format!("HTTP {}", resp.status()),
            Err(e) => last = e.to_string(),
        }
    }
    Err(last)
}

/// Apply remote functions + internal sp00ky schema against the main SurrealDB.
///
/// Runs after user migrations on both deploy AND restore. Without this step,
/// the `_00_metadata`, `_00_query`, and per-table sp00ky events are missing,
/// and the scheduler/SSP can't bootstrap against the DB.
///
/// Idempotent — all DEFINE statements use OVERWRITE.
#[allow(clippy::too_many_arguments)]
/// What a schema-apply pass could NOT do.
///
/// Empty means everything landed. Anything else has to reach the operator and
/// the exit code: a deploy that prints success while the internal schema was
/// skipped is exactly how a broken tenant looks healthy. The meta tables and
/// per-table events the scheduler and SSP bootstrap against are simply absent,
/// and the first symptom is a client that hangs or renders empty hours later,
/// with nothing in the deploy log to connect it to.
#[derive(Default)]
pub(crate) struct SchemaApplyFailures {
    steps: Vec<String>,
    /// Not pushed on purpose: a newer CLI recorded the schema on the database.
    refused: Option<String>,
}

impl SchemaApplyFailures {
    fn refuse(&mut self, why: String) {
        self.refused = Some(why);
    }

    fn record(&mut self, step: &str, err: impl std::fmt::Debug) {
        self.steps.push(format!("{step} failed: {err:?}"));
    }

    fn skipped(&mut self, why: &str) {
        self.steps.push(why.to_string());
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.steps.is_empty() && self.refused.is_none()
    }

    /// Print a block an operator cannot scroll past, naming the consequence.
    pub(crate) fn report(&self, what: &str) {
        if self.is_empty() {
            return;
        }
        if let Some(why) = &self.refused {
            println!();
            println!("  ✖ {what}: the internal Sp00ky schema was NOT pushed.");
            println!("      - {why}");
            println!("    The database keeps the schema the newer CLI pushed.");
            return;
        }
        println!();
        println!("  ✖ {what}: the internal Sp00ky schema did NOT fully apply.");
        for step in &self.steps {
            println!("      - {step}");
        }
        println!("    The tenant is now running an out-of-date internal schema.");
        println!("    Re-run `spky deploy --force-schema` once the cause is fixed.");
    }
}

#[allow(clippy::too_many_arguments)]
fn apply_remote_fns_and_internal_schema(
    db_url: &str,
    db_password: &str,
    deployment_status: &serde_json::Value,
    config: &backend::Sp00kyConfig,
    config_path: &std::path::Path,
    client: &mut CloudClient,
    pid: &str,
    // The backend manifests of THIS deploy, for the machine pool rows. Empty when
    // there are none at hand (a restore), which leaves every pool row untouched.
    pool_manifests: &[serde_json::Value],
) -> SchemaApplyFailures {
    let mut failures = SchemaApplyFailures::default();
    let resolved = config.resolved_surrealdb();

    let surreal_client = if db_password.is_empty() {
        crate::surreal_client::SurrealClient::new_unauthenticated(
            db_url,
            &resolved.namespace,
            &resolved.database,
        )
    } else {
        crate::surreal_client::SurrealClient::new(
            db_url,
            &resolved.namespace,
            &resolved.database,
            "root",
            db_password,
        )
    };

    let mode = config.mode.clone().unwrap_or_default();

    // Never push sp00ky's schema over one a newer CLI recorded.
    if let Err(e) = crate::migrate::guard_schema_downgrade(&surreal_client, db_url, false) {
        println!("  ▸ {e}");
        failures.refuse(format!("{e}"));
        return failures;
    }

    // Bake a STABLE internal endpoint into the DB schema — never an ephemeral
    // container IP, which goes stale on the next Docker redeploy and hangs every
    // SurrealQL `http::` call. See `derive_fn_endpoint`.
    let Some(fn_endpoint) = derive_fn_endpoint(&mode, deployment_status) else {
        println!("  ▸ Warning: could not derive scheduler endpoint; skipping remote functions + internal schema.");
        failures.skipped("could not derive the scheduler endpoint, so nothing was applied");
        return failures;
    };
    let auth_secret = deployment_status["sp00ky_auth_secret"]
        .as_str()
        .map(|s| s.to_string())
        .unwrap_or_else(|| {
            let config_dir = config_path.parent().unwrap_or(std::path::Path::new("."));
            for (_name, app_config) in config.backends() {
                let all_env = resolve_env_for_deploy(&app_config.env, config_dir, client, pid);
                for entry in &all_env {
                    if let Some(val) = entry.strip_prefix("SP00KY_AUTH_SECRET=") {
                        return val.to_string();
                    }
                }
            }
            String::new()
        });

    let functions_sql = crate::schema_builder::build_remote_functions_schema(
        &mode,
        &fn_endpoint,
        &auth_secret,
        &config.impersonation(),
    );
    if let Err(e) = crate::migrate::apply_remote_functions_if_changed(&surreal_client, &functions_sql)
    {
        println!("  ▸ Warning: failed to apply remote functions: {:?}", e);
        failures.record("remote functions", &e);
    }

    let int_schema = config.resolved_schema();
    let int_config_dir = config_path.parent().unwrap_or(std::path::Path::new("."));
    let schema_input_path = int_config_dir.join(&int_schema.schema);
    if schema_input_path.exists() {
        match crate::migrate::apply_internal_schema(
            &surreal_client,
            &schema_input_path,
            Some(config_path),
            &mode,
            Some(&fn_endpoint),
            Some(&auth_secret),
            &mut || load_vault_map_for_deploy(client, pid, true).into_iter().collect(),
        ) {
            Ok(()) => {}
            Err(e) => {
                println!("  ▸ Warning: failed to apply internal schema: {:?}", e);
                failures.record("internal schema", &e);
            }
        }
        // Machine pools, once their tables exist.
        if !config.pools.is_empty() {
            crate::pool_sync::sync_and_report(
                &surreal_client,
                config,
                &crate::pool_sync::PoolEnv::Cloud { manifests: pool_manifests },
            );
        }
    }
    failures
}

/// Version of a frontend app, read from the `version` field of the
/// package.json in its app dir (deploy.context, falling back to the dev
/// workdir). None when no versioned package.json is found — the release row
/// is then skipped with a warning rather than announcing a bogus version.
pub(crate) fn frontend_package_version(
    config_dir: &std::path::Path,
    app: &backend::AppConfig,
) -> Option<String> {
    let mut dirs: Vec<String> = Vec::new();
    if let Some(deploy) = &app.deploy {
        if let Some(ctx) = &deploy.context {
            dirs.push(ctx.clone());
        }
    }
    if let Some(backend::BackendDevConfig::Typed(t)) = &app.dev {
        let wd = match t {
            backend::BackendDevTypedConfig::Npm { workdir, .. } => workdir,
            backend::BackendDevTypedConfig::Docker { workdir, .. } => workdir,
            backend::BackendDevTypedConfig::Uv { workdir, .. } => workdir,
        };
        if let Some(wd) = wd {
            dirs.push(wd.clone());
        }
    }
    for dir in dirs {
        let pkg_path = config_dir.join(&dir).join("package.json");
        let Ok(raw) = fs::read_to_string(&pkg_path) else {
            continue;
        };
        let Ok(pkg) = serde_json::from_str::<serde_json::Value>(&raw) else {
            continue;
        };
        if let Some(v) = pkg.get("version").and_then(|v| v.as_str()) {
            if !v.is_empty() {
                return Some(v.to_string());
            }
        }
    }
    None
}

/// UPSERT the `_00_app_release:<app>` row announcing `version` as the current
/// release of frontend `app`. A system-user write (root, or the free plan's
/// namespace owner); synced live to clients via the `_00_app_release`
/// ingest-notify events (sp00ky.rs), where SDK hooks like
/// `useAppRelease` compare it against the running build and offer/force a
/// reload. Best-effort like `record_schema_hash`: a failure only means clients
/// aren't nudged, never a failed deploy.
pub(crate) fn write_app_release_row(
    surreal_client: &crate::surreal_client::SurrealClient,
    app_name: &str,
    version: &str,
    cache_bust: bool,
    mandatory: bool,
) {
    // App names come from sp00ky.yml keys (identifier-safe) and the version
    // from a parsed package.json; sanitize anyway since this lands in a query.
    let safe_app: String = app_name
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '_')
        .collect();
    let safe_version: String = version
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '.' || *c == '-')
        .collect();
    // UPSERT, deliberately not DELETE + CREATE. The old form was chosen when the
    // SSP circuit skipped `_00_*` tables at bootstrap (an UPDATE to a row the
    // circuit never saw carried no weight). The circuit has loaded
    // `_00_app_release` at bootstrap for a long time now, and the DELETE was
    // doing real damage: SurrealDB cascades a record delete over every graph
    // edge pointing at it, i.e. every client's `_00_list_ref_*` membership edge
    // to the release row, in the same transaction as the scheduler ingest
    // callbacks, while the SSP is writing edges on those very tables. On
    // 2026-09-06 that pattern coincided with a SurrealDB 3.0.5 wedge (accepts
    // TCP, answers nothing, 0% CPU) that the control plane had to heal by
    // recreating the database, and the delete-then-create pair also left the
    // scheduler's replica without the row, which triggered a 15-minute full
    // re-clone on its next start. One UPSERT is one UPDATE (or CREATE) event.
    let q = format!(
        "UPSERT _00_app_release:{app} SET app = '{app}', \
         version = '{version}', cache_bust = {cache_bust}, mandatory = {mandatory}, \
         released_at = time::now();",
        app = safe_app,
        version = safe_version,
        cache_bust = cache_bust,
        mandatory = mandatory,
    );
    // `execute`, not `query`: a statement-level ERR (a permission the login
    // lacks, a failing event) arrives in a 200 response and must not read as
    // success.
    match surreal_client.execute(&q) {
        Ok(_) => println!(
            "  ▸ Release row updated: {} -> v{}{}{}",
            safe_app,
            safe_version,
            if cache_bust { " [cache-bust]" } else { "" },
            if mandatory { " [mandatory]" } else { "" },
        ),
        Err(e) => println!(
            "  ▸ Warning: failed to update release row for '{}' ({e:?}); clients will not be notified.",
            safe_app
        ),
    }
}

/// Publish the query allowlist JSON files `spky generate` wrote
/// (`clientTypes[].queries`) as `_00_query_allowlist:<app>__<version>` rows and
/// prune each app to its current + previous version, so a rollout never refuses
/// the release still open in a tab. Best-effort like `write_app_release_row`
/// under `off`/`warn`; under `enforce` a missing or stale allowlist is an
/// error, because deploying it would refuse every query of the new release.
pub(crate) fn write_query_allowlist_rows(
    surreal_client: &crate::surreal_client::SurrealClient,
    config: &backend::Sp00kyConfig,
    config_dir: &std::path::Path,
    version: &str,
) -> Result<()> {
    let mode = config.sync().query_allowlist();
    let entries_with_queries: Vec<_> = config
        .client_types
        .iter()
        .filter_map(|ct| ct.allowlist_paths(config_dir).map(|paths| (ct, paths)))
        .collect();
    if entries_with_queries.is_empty() {
        if mode != backend::QueryAllowlistMode::Off {
            println!(
                "  ▸ Warning: sync.queryAllowlist is '{}' but no clientTypes entry declares `queries`; the SSP allowlist stays empty.",
                mode.as_str()
            );
        }
        return Ok(());
    }
    let strict = mode == backend::QueryAllowlistMode::Enforce;
    for (ct, (queries_path, json_path)) in entries_with_queries {
        let app: String = ct
            .app
            .clone()
            .or_else(|| config.frontend().map(|(n, _)| n.to_string()))
            .unwrap_or_else(|| "app".to_string())
            .chars()
            .filter(|c| c.is_ascii_alphanumeric() || *c == '_')
            .collect();
        let raw = match fs::read_to_string(&json_path) {
            Ok(r) => r,
            Err(e) => {
                let msg = format!(
                    "query allowlist {} not found ({e}); run `spky generate` and commit it",
                    json_path.display()
                );
                if strict {
                    anyhow::bail!("{msg}");
                }
                println!("  ▸ Warning: {msg}");
                continue;
            }
        };
        let doc: serde_json::Value =
            serde_json::from_str(&raw).with_context(|| format!("parsing {}", json_path.display()))?;
        let entries = doc.get("entries").cloned().unwrap_or_else(|| serde_json::json!([]));
        let source_hash = doc.get("sourceHash").and_then(|v| v.as_str()).unwrap_or("");
        // Stale check: the JSON must have been generated from the query module
        // as it is now, or the deploy ships shapes the app no longer registers.
        if let Ok(src) = fs::read(&queries_path) {
            use sha2::Digest;
            let now = hex::encode(sha2::Sha256::digest(&src));
            if !source_hash.is_empty() && now != source_hash {
                let msg = format!(
                    "query allowlist {} is stale: {} changed since `spky generate`",
                    json_path.display(),
                    queries_path.display()
                );
                if strict {
                    anyhow::bail!("{msg}");
                }
                println!("  ▸ Warning: {msg}");
            }
        }
        let safe_version: String = version
            .chars()
            .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
            .collect();
        let id = format!("{app}__{safe_version}");
        let count = entries.as_array().map(|a| a.len()).unwrap_or(0);
        let q = format!(
            "UPSERT _00_query_allowlist:⟨{id}⟩ SET app = '{app}', version = '{version}', \
             source_hash = '{source_hash}', entries = {entries}, released_at = time::now();",
            version = version.replace('\'', ""),
            entries = serde_json::to_string(&entries)?,
        );
        match surreal_client.query(&q) {
            Ok(res) if res.iter().all(|r| r.status == "OK") => println!(
                "  ▸ Query allowlist published: {} v{} ({} shapes, {})",
                app,
                version,
                count,
                mode.as_str()
            ),
            Ok(res) => {
                let err = res.iter().find(|r| r.status != "OK").and_then(|r| r.result.clone());
                let msg = format!("failed to publish query allowlist for '{app}': {err:?}");
                if strict {
                    anyhow::bail!("{msg}");
                }
                println!("  ▸ Warning: {msg}");
                continue;
            }
            Err(e) => {
                let msg = format!("failed to publish query allowlist for '{app}': {e:?}");
                if strict {
                    anyhow::bail!("{msg}");
                }
                println!("  ▸ Warning: {msg}");
                continue;
            }
        }
        // Keep current + previous. Two statements rather than an ORDER BY
        // subquery: SurrealDB v3 rejects ORDER BY on a field outside a VALUE
        // projection.
        let list = format!(
            "SELECT id, released_at FROM _00_query_allowlist WHERE app = '{app}' ORDER BY released_at DESC;"
        );
        if let Ok(res) = surreal_client.query(&list) {
            let rows = res
                .first()
                .and_then(|r| r.result.as_ref())
                .and_then(|v| v.as_array())
                .cloned()
                .unwrap_or_default();
            for row in rows.iter().skip(2) {
                if let Some(old) = row.get("id").and_then(|v| v.as_str()) {
                    let _ = surreal_client.query(&format!("DELETE {old};"));
                }
            }
        }
    }
    Ok(())
}

/// `spky release <app>`: manually announce a release by updating the app's
/// `_00_app_release` row on the cloud deployment — the same write `spky
/// deploy` performs automatically for frontends, for when you need to (re)set
/// the flags or announce a version without deploying (e.g. after a git-linked
/// deploy that should have been cache-busting, or a store rollout of a mobile
/// app the CLI never deploys).
pub fn release(
    app: String,
    version: Option<String>,
    cache_bust: bool,
    mandatory: bool,
) -> Result<()> {
    let config_path = std::env::current_dir()?.join("sp00ky.yml");
    let config = backend::load_config(&config_path);
    let config_dir = config_path.parent().unwrap_or(std::path::Path::new("."));

    let version = match version {
        Some(v) => v,
        None => {
            let frontend = config
                .frontend()
                .filter(|(n, _)| *n == app)
                .map(|(_, a)| a)
                .ok_or_else(|| {
                    anyhow::anyhow!(
                        "'{}' is not a frontend in sp00ky.yml — pass --version <v> explicitly.",
                        app
                    )
                })?;
            frontend_package_version(config_dir, frontend).ok_or_else(|| {
                anyhow::anyhow!(
                    "No versioned package.json found for frontend '{}' — pass --version <v>.",
                    app
                )
            })?
        }
    };

    let cloud = resolve_cloud_surreal(&config_path)?;
    let resolved = config.resolved_surrealdb();
    let (namespace, database) = cloud.target(&resolved.namespace, &resolved.database);
    let surreal_client = cloud.client(&namespace, &database);
    write_query_allowlist_rows(&surreal_client, &config, config_dir, &version)?;
    write_app_release_row(&surreal_client, &app, &version, cache_bust, mandatory);
    Ok(())
}

/// Resolve the full EnvConfig for cloud deploy, returning "KEY=VAL" strings.
fn resolve_env_for_deploy(
    env: &Option<backend::EnvConfig>,
    config_dir: &std::path::Path,
    client: &mut CloudClient,
    pid: &str,
) -> Vec<String> {
    let env = match env {
        Some(e) => e,
        None => return Vec::new(),
    };
    match env {
        backend::EnvConfig::Source(source) => {
            resolve_deploy_env_source(source, config_dir, client, pid)
        }
        backend::EnvConfig::List(sources) => {
            let mut merged = std::collections::BTreeMap::new();
            for source in sources {
                for entry in resolve_deploy_env_source(source, config_dir, client, pid) {
                    if let Some((k, v)) = entry.split_once('=') {
                        merged.insert(k.to_string(), v.to_string());
                    }
                }
            }
            merged
                .into_iter()
                .map(|(k, v)| format!("{}={}", k, v))
                .collect()
        }
        backend::EnvConfig::PerEnvironment { cloud, .. } => match cloud {
            Some(entry) => resolve_deploy_env_entry(entry, config_dir, client, pid),
            None => Vec::new(),
        },
    }
}

/// Build a backend manifest JSON value.
fn build_backend_manifest(
    name: &str,
    slug: &str,
    image_id: &Option<String>,
    port: u16,
    deploy: &backend::AppDeployConfig,
    merged_env: &[String],
    cmd: &Option<String>,
    working_dir: &Option<String>,
    app_config: &backend::AppConfig,
) -> serde_json::Value {
    let resources = deploy
        .resources
        .clone()
        .unwrap_or(backend::BackendDeployResources {
            vcpus: 1,
            memory: 512,
            disk: 5,
        });
    let mut manifest = serde_json::json!({
        "name": name,
        "image": format!("{}/{}", slug, name),
        "image_hash": image_id,
        "port": port,
        "ports": deploy.ports,
        "expose": deploy.expose,
        "grpc_port": deploy.grpc_port,
        "resources": {
            "vcpus": resources.vcpus,
            "memory_mb": resources.memory,
            "disk_gb": resources.disk,
        },
        "env": merged_env,
        "cmd": cmd,
        "working_dir": working_dir,
        "healthcheck": deploy.healthcheck,
        "timeout": deploy.timeout,
        "timeout_overridable": deploy.timeout_overridable,
    });
    if let Some(ref method) = app_config.method {
        if let Some(ref table) = method.table {
            manifest["method"] = serde_json::json!({
                "type": method.method_type,
                "table": table,
            });
        }
    }
    // A pool backend is not an always-on container the SSPs POST to: the control
    // plane must keep it out of `SPKY_JOB_CONFIG` and run its image on pool
    // machines instead. Absent for every ordinary backend, so an older control
    // plane sees exactly the manifest it always has.
    // Placement. A pool backend is kept off the core host by the control
    // plane; a dedicated machine backend is placed on its VM and proxied, so
    // `expose`, `grpc_port` and `healthcheck` in this manifest apply unchanged.
    if let Some(ref run_on) = app_config.run_on {
        manifest["run_on"] = match (run_on.pool(), run_on.machine()) {
            (Some(pool), _) => serde_json::json!({ "pool": pool }),
            (_, Some(machine)) => serde_json::json!({ "machine": machine }),
            _ => serde_json::Value::Null, // unreachable after validate()
        };
    }
    manifest
}

/// Build auto-injected SPKY_* vars for cloud deploy manifests.
/// These are base vars — the orchestrator adds IP-specific ones (SPKY_DB_URL, SPKY_DB_PASS, etc.)
fn build_spky_cloud_vars(config: &backend::Sp00kyConfig) -> Vec<String> {
    let resolved = config.resolved_surrealdb();
    vec![
        "SPKY_ENV=cloud".into(),
        format!("SPKY_DB_NS={}", resolved.namespace),
        format!("SPKY_DB_NAME={}", resolved.database),
    ]
}

/// [`build_spky_cloud_vars`] plus the app's own (`SPKY_OUTBOX_TABLE`).
fn app_spky_cloud_vars(config: &backend::Sp00kyConfig, app: &backend::AppConfig) -> Vec<String> {
    let mut vars = build_spky_cloud_vars(config);
    vars.extend(app.spky_app_vars().into_iter().map(|(k, v)| format!("{k}={v}")));
    vars
}

/// Warn if a frontend app uses vault without a whitelist.
fn warn_frontend_vault_no_whitelist_deploy(name: &str, env: &Option<backend::EnvConfig>) {
    if let Some(backend::EnvConfig::Source(backend::EnvSource::Str(s))) = env {
        if s == "vault" {
            eprintln!("  \x1b[33mwarning\x1b[0m: Frontend app '{}' uses vault without a whitelist. Consider using vault: [KEY1, KEY2] to avoid exposing all secrets to the frontend.", name);
        }
    }
}

/// Build a frontend manifest JSON value.
fn build_frontend_manifest(
    name: &str,
    slug: &str,
    image_id: &Option<String>,
    port: u16,
    resources: &backend::BackendDeployResources,
    merged_env: &[String],
    cmd: &Option<String>,
    working_dir: &Option<String>,
) -> serde_json::Value {
    serde_json::json!({
        // The frontend's name from sp00ky.yml (e.g. "web"). The control plane
        // exposes the app at `{slug}-{name}.{domain}`; without it the server
        // falls back to "app", silently moving the endpoint to `{slug}-app`.
        "name": name,
        "image": format!("{}/frontend", slug),
        "image_hash": image_id,
        "port": port,
        "resources": {
            "vcpus": resources.vcpus,
            "memory_mb": resources.memory,
            "disk_gb": resources.disk,
        },
        "env": merged_env,
        "cmd": cmd,
        "working_dir": working_dir,
    })
}

/// Free/Cloudflare frontend: build the SPA and upload its static output dir to
/// the control plane (`PUT /frontend-assets`), which publishes it via Cloudflare
/// Workers Static Assets. No Docker image — the SPA talks directly to SurrealDB
/// via the baked `VITE_DB_ENDPOINT`.
fn deploy_static_frontend_cloudflare(
    client: &CloudClient,
    pid: &str,
    slug: &str,
    frontend_name: &str,
    frontend_app: &backend::AppConfig,
    config_dir: &std::path::Path,
    db_endpoint: Option<&str>,
    db_ns: Option<&str>,
    db_db: Option<&str>,
    files_endpoint: Option<&str>,
    relay_endpoint: Option<&str>,
) -> Result<()> {
    let deploy = frontend_app
        .deploy
        .as_ref()
        .context("Frontend app is missing 'deploy' configuration")?;
    let static_cfg = deploy.static_site.as_ref().context(
        "Free-plan frontend needs a 'deploy.static' block ({ build, dir }). \
         Add it under the web app in sp00ky.yml.",
    )?;

    let app_dir = match &deploy.context {
        Some(ctx) => config_dir.join(ctx),
        None => config_dir.to_path_buf(),
    };

    if let Some(build) = &static_cfg.build {
        println!("  Building static frontend ('{}'): {}", frontend_name, build);
        let mut cmd = std::process::Command::new("sh");
        cmd.arg("-c").arg(build).current_dir(&app_dir);
        if let Some(ep) = db_endpoint {
            cmd.env("VITE_DB_ENDPOINT", ep);
            println!("  DB endpoint: {}", ep);
        }
        if let Some(ns) = db_ns {
            cmd.env("VITE_DB_NS", ns);
        }
        if let Some(db) = db_db {
            cmd.env("VITE_DB_DB", db);
        }
        if db_ns.is_some() || db_db.is_some() {
            println!("  DB ns/db: {}/{}", db_ns.unwrap_or("-"), db_db.unwrap_or("-"));
        }
        // `r2` bucket files go through the SSP Worker. A value the caller
        // exported (a custom domain) wins.
        if let Some(files) = files_endpoint.filter(|_| std::env::var_os("VITE_SPKY_FILES_ENDPOINT").is_none()) {
            cmd.env("VITE_SPKY_FILES_ENDPOINT", files);
            println!("  Files endpoint: {}", files);
        }
        // `relay: true`: the client's `channels.relay`. A value the caller
        // exported wins, as for the files endpoint.
        if let Some(relay) = relay_endpoint.filter(|_| std::env::var_os("VITE_SPKY_RELAY_URL").is_none()) {
            cmd.env("VITE_SPKY_RELAY_URL", relay);
            println!("  Relay endpoint: {}", relay);
        }
        let status = cmd
            .stdout(std::process::Stdio::inherit())
            .stderr(std::process::Stdio::inherit())
            .status()
            .context("Failed to run static frontend build")?;
        if !status.success() {
            bail!("Static frontend build failed");
        }
    }

    let dist_dir = app_dir.join(&static_cfg.dir);
    if !dist_dir.is_dir() {
        bail!(
            "Static output dir not found: {} (set deploy.static.dir)",
            dist_dir.display()
        );
    }

    // gzip'd tar of the built dir contents (files at the archive root).
    let tmp_tar = std::env::temp_dir().join(format!("sp00ky-{}-web.tar.gz", slug));
    let _ = fs::remove_file(&tmp_tar);
    let tar_status = std::process::Command::new("tar")
        .arg("-czf")
        .arg(&tmp_tar)
        .arg("-C")
        .arg(&dist_dir)
        .arg(".")
        .status()
        .context("Failed to tar static frontend")?;
    if !tar_status.success() {
        bail!("Failed to archive static frontend dir");
    }

    let data = fs::read(&tmp_tar).context("Failed to read static frontend archive")?;
    let total = data.len();
    println!(
        "  Uploading static frontend ({:.1}KB)...",
        total as f64 / 1024.0
    );
    let url = format!(
        "{}/v1/projects/{}/frontend-assets",
        upload_url_for(&client.base_url, total),
        pid
    );
    let progress = ProgressReader::new(&data, total, "  Uploading frontend");
    match ureq::put(&url)
        .set("Authorization", &client.auth_header())
        .set("Content-Type", "application/gzip")
        .set("Content-Length", &total.to_string())
        .send(progress)
    {
        Ok(_) => println!(),
        Err(ureq::Error::Status(code, resp)) => {
            println!();
            let body = resp.into_string().unwrap_or_default();
            bail!("Frontend asset upload failed (HTTP {}): {}", code, body);
        }
        Err(ureq::Error::Transport(t)) => {
            println!();
            bail!("Frontend asset upload failed: {}", t);
        }
    }
    let _ = fs::remove_file(&tmp_tar);
    println!("  Static frontend uploaded — will publish on Cloudflare.");
    Ok(())
}

/// esbuild release Worker backends are bundled with, pinned so the same source
/// always gives the same bundle (and bundle hash).
const WORKER_ESBUILD_VERSION: &str = "0.27.5";

/// Node's built-in modules (`module.builtinModules` of Node 22, without the
/// `_`-prefixed internals). Under `nodejs_compat` the Workers runtime resolves
/// them without the `node:` prefix too, so the bundle keeps them as imports.
const NODE_BUILTIN_MODULES: &[&str] = &[
    "assert", "assert/strict", "async_hooks", "buffer", "child_process", "cluster",
    "console", "constants", "crypto", "dgram", "diagnostics_channel", "dns",
    "dns/promises", "domain", "events", "fs", "fs/promises", "http", "http2", "https",
    "inspector", "inspector/promises", "module", "net", "os", "path", "path/posix",
    "path/win32", "perf_hooks", "process", "punycode", "querystring", "readline",
    "readline/promises", "repl", "stream", "stream/consumers", "stream/promises",
    "stream/web", "string_decoder", "sys", "timers", "timers/promises", "tls",
    "trace_events", "tty", "url", "util", "util/types", "v8", "vm", "wasi",
    "worker_threads", "zlib",
];

/// True when the flags turn on the runtime's Node.js compatibility layer.
fn worker_has_nodejs_compat(worker: &backend::WorkerDeployConfig) -> bool {
    worker
        .compatibility_flags
        .iter()
        .any(|f| f == "nodejs_compat" || f == "nodejs_compat_v2")
}

/// `npx` arguments that bundle a Worker backend's entry into one ESM module.
/// `node:*` and `cloudflare:*` imports stay external for workerd to resolve,
/// and so do bare Node builtins (`buffer`) under `nodejs_compat`; each
/// `textModules` glob's extension is imported as a string. `.wasm` imports
/// stay imports too: the deploy ships each file as a wasm module beside the
/// bundle (see [`worker_wasm_imports`]), found through the metafile written
/// next to `outfile`.
fn worker_esbuild_args(
    entry: &std::path::Path,
    outfile: &std::path::Path,
    worker: &backend::WorkerDeployConfig,
) -> Vec<String> {
    let mut args: Vec<String> = vec![
        "--yes".into(),
        format!("esbuild@{}", WORKER_ESBUILD_VERSION),
        entry.to_string_lossy().to_string(),
        "--bundle".into(),
        "--format=esm".into(),
        "--platform=neutral".into(),
        "--conditions=workerd,worker,browser".into(),
        "--main-fields=module,main".into(),
        "--external:node:*".into(),
        "--external:cloudflare:*".into(),
        "--external:*.wasm".into(),
        format!("--metafile={}", worker_metafile(outfile).to_string_lossy()),
    ];
    if worker_has_nodejs_compat(worker) {
        args.extend(NODE_BUILTIN_MODULES.iter().map(|m| format!("--external:{}", m)));
    }
    let mut seen: Vec<&str> = Vec::new();
    for ext in worker
        .text_modules
        .iter()
        .filter_map(|g| backend::text_module_extension(g))
    {
        if !seen.contains(&ext) {
            seen.push(ext);
            args.push(format!("--loader:.{}=text", ext));
        }
    }
    args.push(format!("--outfile={}", outfile.to_string_lossy()));
    args
}

/// Where esbuild writes the metafile of the bundle `outfile`.
fn worker_metafile(outfile: &std::path::Path) -> std::path::PathBuf {
    let mut name = outfile.as_os_str().to_owned();
    name.push(".meta.json");
    std::path::PathBuf::from(name)
}

/// The line that carries one wasm module of a Worker backend after its
/// bundle: `//# sp00ky-wasm-module <name> <base64>`. The SSP Worker's host
/// (`apps/ssp-cf/js/routing.mjs::bundleModules`) splits them off again and
/// hands each to the Worker Loader as a wasm module, so the backend imports
/// a compiled `WebAssembly.Module` (code generation from bytes is not
/// allowed in a Worker).
const WASM_MODULE_LINE: &str = "//# sp00ky-wasm-module ";

/// A `.wasm` file a Worker backend imports, and the module name it ships as.
#[derive(Debug, PartialEq)]
struct WasmImport {
    /// The import specifier as esbuild left it in the bundle.
    specifier: String,
    path: std::path::PathBuf,
    /// `<sha256 prefix>-<file name>`: a plain module name next to `main.js`.
    module: String,
}

/// The `.wasm` files the bundle imports, from esbuild's metafile (its input
/// paths are relative to `app_dir`, where esbuild ran). A relative specifier
/// is resolved from its importer, a bare one (`loro-crdt/web/x.wasm`) from
/// the `node_modules` directories above it, the way Node finds a package
/// file.
fn worker_wasm_imports(metafile: &serde_json::Value, app_dir: &std::path::Path) -> Result<Vec<WasmImport>> {
    use sha2::Digest;

    let mut found: Vec<WasmImport> = Vec::new();
    let inputs = metafile.get("inputs").and_then(|v| v.as_object());
    for (importer, input) in inputs.into_iter().flatten() {
        let imports = input.get("imports").and_then(|v| v.as_array());
        for import in imports.into_iter().flatten() {
            let external = import.get("external").and_then(|v| v.as_bool()).unwrap_or(false);
            let Some(specifier) = import.get("path").and_then(|v| v.as_str()) else {
                continue;
            };
            if !external || !specifier.ends_with(".wasm") {
                continue;
            }
            let from = app_dir.join(importer);
            let dir = from.parent().unwrap_or(app_dir);
            let path = if specifier.starts_with("./") || specifier.starts_with("../") {
                Some(dir.join(specifier))
            } else if specifier.starts_with('/') {
                Some(std::path::PathBuf::from(specifier))
            } else {
                dir.ancestors()
                    .map(|d| d.join("node_modules").join(specifier))
                    .find(|p| p.is_file())
            };
            let path = match path.filter(|p| p.is_file()) {
                Some(p) => fs::canonicalize(&p).unwrap_or(p),
                None => bail!(
                    "{} imports \"{}\", but the file was not found (a package's \"exports\" map is not followed: import the file by its path in the package)",
                    importer,
                    specifier
                ),
            };
            if let Some(seen) = found.iter().find(|w| w.specifier == specifier) {
                if seen.path != path {
                    bail!(
                        "\"{}\" names two different wasm files ({} and {}): import them by distinct paths",
                        specifier,
                        seen.path.display(),
                        path.display()
                    );
                }
                continue;
            }
            let bytes = fs::read(&path).context(format!("Failed to read {}", path.display()))?;
            let file = path.file_name().map(|f| f.to_string_lossy().to_string()).unwrap_or_default();
            let module = format!("{}-{}", &hex::encode(sha2::Sha256::digest(&bytes))[..16], file);
            found.push(WasmImport { specifier: specifier.to_string(), path, module });
        }
    }
    Ok(found)
}

/// The upload of a Worker backend: the bundle with each wasm import pointed
/// at its module (`./<module>`), then one [`WASM_MODULE_LINE`] per file.
fn append_wasm_modules(bundle: &str, wasm: &[WasmImport]) -> Result<Vec<u8>> {
    use base64::Engine as _;

    let mut code = bundle.trim_end().to_string();
    for w in wasm {
        let target = format!("\"./{}\"", w.module);
        let quoted = format!("\"{}\"", w.specifier);
        let mut hits = 0;
        for (before, after) in [
            (format!("from {}", quoted), format!("from {}", target)),
            (format!("import {}", quoted), format!("import {}", target)),
            (format!("import({})", quoted), format!("import({})", target)),
        ] {
            hits += code.matches(&before).count();
            code = code.replace(&before, &after);
        }
        if hits == 0 {
            bail!("the bundle imports \"{}\" in a way the deploy cannot ship", w.specifier);
        }
    }
    for w in wasm {
        let bytes = fs::read(&w.path).context(format!("Failed to read {}", w.path.display()))?;
        code.push('\n');
        code.push_str(WASM_MODULE_LINE);
        code.push_str(&w.module);
        code.push(' ');
        code.push_str(&base64::engine::general_purpose::STANDARD.encode(bytes));
    }
    code.push('\n');
    Ok(code.into_bytes())
}

/// The modules esbuild reported as `Could not resolve "<module>"`, in order,
/// without repeats.
fn esbuild_unresolved_imports(stderr: &str) -> Vec<String> {
    let mut modules: Vec<String> = Vec::new();
    for rest in stderr.split("Could not resolve \"").skip(1) {
        if let Some((module, _)) = rest.split_once('"') {
            if !modules.iter().any(|m| m == module) {
                modules.push(module.to_string());
            }
        }
    }
    modules
}

/// The deploy error for a failed bundle: names each unresolved import, with
/// the way out for a Node builtin.
fn worker_bundle_error(name: &str, worker: &backend::WorkerDeployConfig, stderr: &str) -> String {
    let unresolved = esbuild_unresolved_imports(stderr);
    if unresolved.is_empty() {
        return format!("Bundling Worker backend '{}' failed", name);
    }
    let hint = if worker_has_nodejs_compat(worker) {
        "Import Node builtins as `node:<name>`, or drop the dependency that imports it."
    } else {
        "Import Node builtins as `node:<name>` and add `nodejs_compat` to worker.compatibilityFlags, \
         or drop the dependency that imports it."
    };
    format!(
        "Bundling Worker backend '{}' failed: could not resolve {}. {}",
        name,
        unresolved
            .iter()
            .map(|m| format!("\"{}\"", m))
            .collect::<Vec<_>>()
            .join(", "),
        hint
    )
}

/// Where esbuild runs for a Worker backend: the nearest directory above its
/// entry that holds a package.json (its app dir), else the project root.
fn worker_app_dir(entry: &std::path::Path, config_dir: &std::path::Path) -> std::path::PathBuf {
    entry
        .ancestors()
        .skip(1)
        .take_while(|d| d.starts_with(config_dir))
        .find(|d| d.join("package.json").is_file())
        .unwrap_or(config_dir)
        .to_path_buf()
}

/// Free/Cloudflare Worker backend: bundle the entry with esbuild and upload the
/// bundle (`PUT /worker-backends/{name}?hash=`). The control plane ships it with
/// the project's SSP Worker, which loads it as a Dynamic Worker. Returns the
/// bundle's sha256 (hex), which names this version of the code.
fn deploy_worker_backend_cloudflare(
    client: &CloudClient,
    pid: &str,
    slug: &str,
    name: &str,
    worker: &backend::WorkerDeployConfig,
    config_dir: &std::path::Path,
) -> Result<String> {
    use sha2::Digest;

    let entry = config_dir.join(&worker.entry);
    if !entry.is_file() {
        bail!(
            "Worker backend '{}': entry not found: {}",
            name,
            entry.display()
        );
    }
    let app_dir = worker_app_dir(&entry, config_dir);
    let outfile = std::env::temp_dir().join(format!("sp00ky-{}-{}-worker.js", slug, name));
    let _ = fs::remove_file(&outfile);
    let _ = fs::remove_file(worker_metafile(&outfile));

    println!(
        "  Bundling Worker backend '{}' ({}) with esbuild {}...",
        name,
        worker.entry,
        WORKER_ESBUILD_VERSION
    );
    // npx gets a prefix outside the project: inside a pnpm workspace npm 12
    // finds the pinned esbuild in `node_modules/.pnpm`, takes it as installed
    // and runs a bin pnpm never linked ("esbuild: command not found"). esbuild
    // itself still runs in the app dir and resolves imports from the entry.
    let npx_prefix = std::env::temp_dir().join("sp00ky-esbuild");
    fs::create_dir_all(&npx_prefix).context("Failed to create the esbuild npx prefix")?;
    // stderr is captured (and echoed) to name the imports esbuild could not resolve.
    let output = std::process::Command::new("npx")
        .arg("--prefix")
        .arg(&npx_prefix)
        .args(worker_esbuild_args(&entry, &outfile, worker))
        .current_dir(&app_dir)
        .stdout(std::process::Stdio::inherit())
        .stderr(std::process::Stdio::piped())
        .output()
        .context("Failed to run esbuild (is Node.js with npx installed?)")?;
    let stderr = String::from_utf8_lossy(&output.stderr);
    eprint!("{}", stderr);
    if !output.status.success() {
        bail!("{}", worker_bundle_error(name, worker, &stderr));
    }

    let data = fs::read(&outfile)
        .context(format!("Failed to read the bundle of Worker backend '{}'", name))?;
    let _ = fs::remove_file(&outfile);
    let metafile = worker_metafile(&outfile);
    let meta = fs::read(&metafile)
        .context(format!("Failed to read the esbuild metafile of Worker backend '{}'", name))?;
    let _ = fs::remove_file(&metafile);
    let meta: serde_json::Value = serde_json::from_slice(&meta)
        .context(format!("The esbuild metafile of Worker backend '{}' is not JSON", name))?;
    let wasm = worker_wasm_imports(&meta, &app_dir)
        .map_err(|e| anyhow::anyhow!("Worker backend '{}': {}", name, e))?;
    let data = if wasm.is_empty() {
        data
    } else {
        for w in &wasm {
            println!("  Shipping wasm module {} ({})", w.module, w.specifier);
        }
        let bundle = String::from_utf8(data)
            .context(format!("The bundle of Worker backend '{}' is not UTF-8", name))?;
        append_wasm_modules(&bundle, &wasm)
            .map_err(|e| anyhow::anyhow!("Worker backend '{}': {}", name, e))?
    };
    let hash = hex::encode(sha2::Sha256::digest(&data));
    println!(
        "  Uploading Worker backend '{}' ({:.1}KB)...",
        name,
        data.len() as f64 / 1024.0
    );
    let url = format!(
        "{}/v1/projects/{}/worker-backends/{}?hash={}",
        upload_url_for(&client.base_url, data.len()),
        pid,
        name,
        hash
    );
    match ureq::put(&url)
        .set("Authorization", &client.auth_header())
        .set("Content-Type", "application/javascript")
        .send_bytes(&data)
    {
        Ok(_) => {}
        Err(ureq::Error::Status(code, resp)) => {
            let body = resp.into_string().unwrap_or_default();
            bail!(
                "Worker backend upload failed for '{}' (HTTP {}): {}",
                name,
                code,
                body
            );
        }
        Err(ureq::Error::Transport(t)) => {
            bail!("Worker backend upload failed for '{}': {}", name, t);
        }
    }
    Ok(hash)
}

/// A Worker backend's runtime env: the `SPKY_*` base, then its own `env`
/// (vault included), which wins. Sent as an object, not `KEY=VAL` strings.
fn worker_backend_env(
    spky_vars: &[String],
    user_env: &[String],
) -> serde_json::Map<String, serde_json::Value> {
    let mut env = std::collections::BTreeMap::new();
    for entry in spky_vars.iter().chain(user_env) {
        if let Some((k, v)) = entry.split_once('=') {
            env.insert(k.to_string(), serde_json::Value::String(v.to_string()));
        }
    }
    env.into_iter().collect()
}

/// One `worker_backends` entry of the deploy body.
fn build_worker_backend_manifest(
    name: &str,
    hash: &str,
    worker: &backend::WorkerDeployConfig,
    env: serde_json::Map<String, serde_json::Value>,
) -> serde_json::Value {
    let workflows: Vec<serde_json::Value> = worker
        .workflows
        .iter()
        .map(|w| serde_json::json!({ "binding": w.binding, "class": w.class }))
        .collect();
    serde_json::json!({
        "name": name,
        "hash": hash,
        "compatibility_date": worker.resolved_compatibility_date(),
        "compatibility_flags": worker.compatibility_flags,
        "cpu_ms": worker.cpu_ms,
        "ai": worker.ai,
        "workflows": workflows,
        "expose": worker.expose,
        "env": env,
    })
}

/// Free (Cloudflare): SPKY_JOB_CONFIG for the SSP Worker, one entry per outbox
/// backend it can dispatch to. A Worker backend's jobs go to `worker://<name>`,
/// which the SSP Worker serves in-isolate; any other backend needs a public
/// `baseUrl` the Worker can reach, and is skipped without one.
fn cloudflare_job_config(config: &backend::Sp00kyConfig) -> serde_json::Value {
    let mut entries: Vec<serde_json::Value> = Vec::new();
    for (name, app) in config.backends() {
        let Some(m) = &app.method else { continue };
        if !matches!(m.method_type, crate::backend::MethodType::Outbox) {
            continue;
        }
        let Some(table) = m.table.as_ref() else { continue };
        let base_url = if app.worker.is_some() {
            // A devOnly Worker backend is never bundled, so nothing serves it.
            if !app.deploys() {
                continue;
            }
            format!("worker://{}", name)
        } else if let Some(url) = &app.base_url {
            url.clone()
        } else {
            continue;
        };
        // The backend's own bearer check runs unchanged: the job request
        // carries `auth.token` as on a VM (`spky dev` does the same).
        let mut entry = serde_json::json!({
            "name": name,
            "base_url": base_url,
            "table": table,
        });
        if let Some(token) = app.auth.as_ref().and_then(|a| a.token.clone()) {
            entry["auth_token"] = serde_json::json!(token);
        }
        // The request timeout is `deploy.timeout`, the key a VM deploy and
        // `spky dev` read, so one setting covers all three. Without it the
        // runner aborts the call at its 10 s default.
        if let Some(deploy) = &app.deploy {
            if let Some(timeout) = deploy.timeout {
                entry["timeout"] = serde_json::json!(timeout);
            }
            if let Some(overridable) = deploy.timeout_overridable {
                entry["timeout_overridable"] = serde_json::json!(overridable);
            }
        }
        entries.push(entry);
    }
    serde_json::json!(entries)
}

/// What `spky deploy --json` reports in its last line.
#[derive(Debug, Default, Clone, PartialEq)]
pub struct DeployReport {
    pub slug: Option<String>,
    pub app_url: Option<String>,
    pub db_url: Option<String>,
    pub deployment_id: Option<String>,
    pub status: Option<String>,
    /// A free preview's deadline (RFC 3339), read after the deploy started it.
    pub preview_expires_at: Option<String>,
}

impl DeployReport {
    /// Take the app and database URLs from a deployment status response:
    /// `urls.app` / `urls.db` (Cloudflare projects), else the frontend's own
    /// entry and `urls.surrealdb` (VM projects).
    pub fn record_urls(&mut self, status: &serde_json::Value, frontend: Option<&str>) {
        let urls = &status["urls"];
        let get = |k: &str| urls[k].as_str().filter(|s| !s.is_empty()).map(str::to_string);
        if let Some(app) = get("app").or_else(|| frontend.and_then(get)) {
            self.app_url = Some(app);
        }
        if let Some(db) = get("db").or_else(|| get("surrealdb")) {
            self.db_url = Some(db);
        }
        if let Some(st) = status["deployment"]["status"].as_str() {
            self.status = Some(st.to_string());
        }
        if self.deployment_id.is_none() {
            self.deployment_id = id_string(&status["deployment"]["id"]);
        }
    }

    /// The `--json` line: `{slug, app_url?, db_url?, deployment_id, status,
    /// duration_ms}`, plus `error` when the deploy failed.
    pub fn to_json(&self, duration_ms: u128, error: Option<&str>) -> serde_json::Value {
        let mut v = serde_json::json!({
            "slug": self.slug,
            "deployment_id": self.deployment_id,
            "status": if error.is_some() {
                "failed".to_string()
            } else {
                self.status.clone().unwrap_or_else(|| "running".to_string())
            },
            "duration_ms": duration_ms as u64,
        });
        if let Some(u) = &self.app_url {
            v["app_url"] = serde_json::json!(u);
        }
        if let Some(u) = &self.db_url {
            v["db_url"] = serde_json::json!(u);
        }
        if let Some(t) = &self.preview_expires_at {
            v["preview"] = serde_json::json!({ "expires_at": t, "keep": "spky claim" });
        }
        if let Some(e) = error {
            v["error"] = serde_json::json!(e);
        }
        v
    }
}

fn id_string(v: &serde_json::Value) -> Option<String> {
    v.as_str()
        .map(str::to_string)
        .or_else(|| v.as_u64().map(|n| n.to_string()))
}

/// `spky deploy`; with `json`, also one machine-readable line on stdout at
/// the end, success or not, so an agent never has to scrape the log.
pub fn deploy_reporting(
    upgrade: bool,
    clean: bool,
    only: Vec<String>,
    cache_bust: bool,
    mandatory: bool,
    json: bool,
) -> Result<()> {
    let started = std::time::Instant::now();
    let mut report = DeployReport::default();
    let result = deploy(upgrade, clean, only, cache_bust, mandatory, &mut report);
    if json {
        let err = result.as_ref().err().map(|e| format!("{e:#}"));
        println!(
            "{}",
            report.to_json(started.elapsed().as_millis(), err.as_deref())
        );
    }
    result
}

fn deploy(
    upgrade: bool,
    clean: bool,
    only: Vec<String>,
    cache_bust: bool,
    mandatory: bool,
    report: &mut DeployReport,
) -> Result<()> {
    // Guided flow: ensure login → project → billing before expensive work
    let creds = ensure_login()?;
    let mut client = CloudClient::new(&creds);
    let (slug, project) = ensure_deploy_project(&mut client)?;
    report.slug = Some(slug.clone());
    let is_preview = project["plan"].as_str() == Some("preview");
    let pid = project_id(&project);
    let mut platform = project
        .get("platform")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    // Derive the platform from the plan if the API omitted it (older
    // responses), so a Cloudflare project takes the static-frontend path.
    if platform.is_empty() {
        if let Some(plan) = project.get("plan").and_then(|v| v.as_str()) {
            platform = platform_for_plan(plan).to_string();
        }
    }
    ensure_billing_active(&mut client, &slug, &project)?;

    println!();
    println!("Deploying project '{}'...", slug);

    // Collected rather than printed-and-forgotten: this decides the exit code,
    // so a deploy cannot report success while the internal schema was skipped.
    let mut schema_failures = SchemaApplyFailures::default();

    // Load sp00ky.yml and find deployable apps
    let config_path = std::env::current_dir()?.join("sp00ky.yml");
    let config = backend::load_config(&config_path);
    config.validate()?;

    // The scheduler/SSP version policy from `version:`. Read here, before any
    // image is built: a typo in it should cost seconds, not a full build.
    let infra_version = config.cloud_version_policy()?;
    print_version_policy(&infra_version, upgrade);

    // A control plane that does not know `machines` would take a backend with
    // `runOn: { machine }` for a pool backend and run nothing for it, quietly.
    if !config.machines.is_empty() && !cloud_has_feature(&mut client, "dedicated_machines") {
        bail!(
            "sp00ky.yml declares `machines:` ({}), but this control plane does not offer dedicated machines",
            config.machines.keys().cloned().collect::<Vec<_>>().join(", ")
        );
    }
    // A control plane that predates public ports on dedicated machines would
    // accept `deploy.ports` and never publish or open them: the backend would
    // come up with its raw ports silently closed.
    let ported: Vec<&str> = config
        .apps
        .iter()
        .filter(|(_, app)| {
            app.machine().is_some()
                && app.deploy.as_ref().is_some_and(|d| d.ports.as_ref().is_some_and(|p| !p.is_empty()))
        })
        .map(|(name, _)| name.as_str())
        .collect();
    if !ported.is_empty() && !cloud_has_feature(&mut client, "dedicated_ports") {
        bail!(
            "{} declare `deploy.ports` on a dedicated machine, but this control plane cannot open ports on one",
            ported.join(", ")
        );
    }

    // --only: restrict this deploy to a subset of apps. The selected apps are
    // built/uploaded and sent with `partial: true`; the control plane merges them
    // over the previous deployment so every other running service is left alone.
    // Validate names up-front against the deployable apps in sp00ky.yml.
    let only_filter: Option<std::collections::HashSet<String>> = if only.is_empty() {
        None
    } else {
        let mut valid: std::collections::HashSet<String> = std::collections::HashSet::new();
        for (n, _) in config.backends() {
            valid.insert(n.to_string());
        }
        for (n, _) in config.docker_apps() {
            valid.insert(n.to_string());
        }
        if let Some((n, _)) = config.frontend() {
            valid.insert(n.to_string());
        }
        let unknown: Vec<String> = only
            .iter()
            .filter(|n| !valid.contains(n.as_str()))
            .cloned()
            .collect();
        if !unknown.is_empty() {
            let mut names: Vec<String> = valid.into_iter().collect();
            names.sort();
            bail!(
                "--only: unknown app(s): {}. Valid apps: {}",
                unknown.join(", "),
                names.join(", ")
            );
        }
        Some(only.iter().cloned().collect())
    };
    let is_partial = only_filter.is_some();

    let config_dir = config_path.parent().unwrap_or(std::path::Path::new("."));
    let mut backend_manifests: Vec<serde_json::Value> = Vec::new();
    // The project's build registry: images are pushed (only their new layers)
    // and run by digest instead of uploaded as rootfs tarballs. None on a
    // control plane without one, and for the free plan's static frontend.
    let registry = if platform == "cloudflare" {
        None
    } else {
        project_registry(&mut client, &pid)
    };
    let mut external_backends: Vec<serde_json::Value> = Vec::new();
    // Free (Cloudflare): backends that run as Dynamic Workers in the SSP Worker.
    let mut worker_backends: Vec<serde_json::Value> = Vec::new();

    for (name, app_config) in config.backends() {
        // devOnly apps are local-only (started by `spky dev`); never deployed.
        if !app_config.deploys() {
            println!("  Skipping devOnly backend '{}' (local dev only)", name);
            continue;
        }
        // External backends are self-hosted — skip cloud deployment
        if app_config.resolved_hosting() == HostingMode::External {
            println!(
                "  Skipping external backend '{}' (self-hosted at {})",
                name,
                app_config.base_url.as_deref().unwrap_or("?")
            );
            external_backends.push(serde_json::json!({
                "name": name,
                "base_url": app_config.base_url,
            }));
            continue;
        }
        // --only: skip building backends not in the selected subset.
        if let Some(ref f) = only_filter {
            if !f.contains(name) {
                println!("  Skipping backend '{}' (not in --only)", name);
                continue;
            }
        }

        // Worker backend on a Cloudflare project: bundled and uploaded, no
        // Docker image. Checked before `deploy`, which a Worker backend need
        // not have.
        if let Some(worker) = &app_config.worker {
            if platform == "cloudflare" {
                let hash =
                    deploy_worker_backend_cloudflare(&client, &pid, &slug, name, worker, config_dir)?;
                let user_env = resolve_env_for_deploy(&app_config.env, config_dir, &mut client, &pid);
                let env = worker_backend_env(&app_spky_cloud_vars(&config, app_config), &user_env);
                worker_backends.push(build_worker_backend_manifest(name, &hash, worker, env));
                println!("  Worker backend '{}' ready for deployment.", name);
                continue;
            }
            crate::ui::warn(format!(
                "Backend '{}' sets `worker`, which only a Cloudflare project runs; \
                 it deploys from its Dockerfile here.",
                name
            ));
        }

        let deploy = match &app_config.deploy {
            Some(d) => d,
            None => continue,
        };

        // Resolve Dockerfile path
        let dockerfile = deploy
            .dockerfile
            .clone()
            .unwrap_or_else(|| match &app_config.dev {
                Some(BackendDevConfig::Typed(BackendDevTypedConfig::Docker { file, .. })) => {
                    file.clone()
                }
                _ => "Dockerfile".to_string(),
            });

        let dockerfile_path = config_dir.join(&dockerfile);
        if !dockerfile_path.exists() {
            bail!(
                "Dockerfile not found for backend '{}': {}",
                name,
                dockerfile_path.display()
            );
        }

        let context_dir = match &deploy.context {
            Some(ctx) => config_dir.join(ctx),
            None => config_dir.to_path_buf(),
        };
        let image_tag = format!("sp00ky-backend-{}:deploy", name);
        let port = app_config.deploy_port();

        // Build Docker image
        println!(
            "  Building image for backend '{}' (dockerfile={}, context={})...",
            name,
            dockerfile_path.display(),
            context_dir.display()
        );
        let mut docker_build_args = vec![
            "build".to_string(),
            "--platform".to_string(),
            "linux/amd64".to_string(),
            "-t".to_string(),
            image_tag.clone(),
            "-f".to_string(),
            dockerfile_path.to_string_lossy().to_string(),
        ];
        // Build-time args (deploy.build_args): resolved from the same env shapes
        // as runtime env (incl. vault), passed only to `docker build`. Never added
        // to the container's runtime env. Mirrors the git-linked builder.
        for kv in resolve_env_for_deploy(&deploy.build_args, config_dir, &mut client, &pid) {
            docker_build_args.push("--build-arg".to_string());
            docker_build_args.push(kv);
        }
        docker_build_args.push(context_dir.to_string_lossy().to_string());
        let build_status = std::process::Command::new("docker")
            .args(&docker_build_args)
            .stdout(std::process::Stdio::inherit())
            .stderr(std::process::Stdio::inherit())
            .status()
            .context(format!("Failed to run docker build for backend '{}'", name))?;

        if !build_status.success() {
            bail!("Docker build failed for backend '{}'", name);
        }

        // Resolve env vars:
        //   image Config.Env (seeds PATH, LANG, venv, NODE_ENV, etc. —
        //     stripped by `docker export` so we have to carry them over
        //     in the manifest)
        //   → SPKY_* base
        //   → user config (wins on conflicts)
        let spky_vars = app_spky_cloud_vars(&config, app_config);
        let user_env = resolve_env_for_deploy(&app_config.env, config_dir, &mut client, &pid);
        let image_env = get_docker_env(&image_tag);
        let mut env_map = std::collections::BTreeMap::new();
        for entry in &image_env {
            if let Some((k, v)) = entry.split_once('=') {
                env_map.insert(k.to_string(), v.to_string());
            }
        }
        for entry in &spky_vars {
            if let Some((k, v)) = entry.split_once('=') {
                env_map.insert(k.to_string(), v.to_string());
            }
        }
        for entry in &user_env {
            if let Some((k, v)) = entry.split_once('=') {
                env_map.insert(k.to_string(), v.to_string());
            }
        }
        let merged_env: Vec<String> = env_map
            .into_iter()
            .map(|(k, v)| format!("{}={}", k, v))
            .collect();
        let working_dir = get_docker_workdir(&image_tag);

        // Check if image changed since last deploy (skip export+upload if unchanged)
        let image_id = get_docker_image_id(&image_tag);

        // Build registry. Pool and dedicated machine backends keep the tarball:
        // their VMs download it from the control plane.
        if let (Some(reg), true) = (&registry, app_config.run_on.is_none()) {
            match push_to_registry(reg, &image_tag, &slug, name) {
                Ok((pull_ref, digest)) => {
                    let cmd = match get_docker_cmd(&image_tag) {
                        Some(c) => Some(c),
                        None => deploy.cmd.clone(),
                    };
                    let mut manifest = build_backend_manifest(
                        name,
                        &slug,
                        &image_id,
                        port,
                        deploy,
                        &merged_env,
                        &cmd,
                        &working_dir,
                        app_config,
                    );
                    use_registry_image(&mut manifest, &pull_ref, &digest);
                    backend_manifests.push(manifest);
                    println!("  Backend '{}' ready for deployment.", name);
                    continue;
                }
                Err(e) => println!(
                    "  Registry push failed for '{}' ({:#}); uploading a tarball instead.",
                    name, e
                ),
            }
        }
        if let Some(ref id) = image_id {
            if let Some(remote_hash) = get_remote_image_hash(&client, &pid, name) {
                if remote_hash == *id {
                    println!("  Image for backend '{}' unchanged, skipping upload.", name);
                    let cmd = match get_docker_cmd(&image_tag) {
                        Some(c) => Some(c),
                        None => deploy.cmd.clone(),
                    };
                    backend_manifests.push(build_backend_manifest(
                        name,
                        &slug,
                        &image_id,
                        port,
                        deploy,
                        &merged_env,
                        &cmd,
                        &working_dir,
                        app_config,
                    ));
                    println!("  Backend '{}' ready for deployment.", name);
                    continue;
                }
            }
        }

        // Export image as flat rootfs tar.gz (not layered docker save)
        let tmp_tar = std::env::temp_dir().join(format!("sp00ky-{}-{}.tar.gz", slug, name));
        println!("  Exporting image for backend '{}'...", name);
        let container_name = format!("sp00ky-export-{}-{}", slug, name);
        let _ = std::process::Command::new("docker")
            .args(["rm", "-f", &container_name])
            .output();
        let create_out = std::process::Command::new("docker")
            .args(["create", "--name", &container_name, &image_tag])
            .output()
            .context(format!("Failed to create container for backend '{}'", name))?;
        if !create_out.status.success() {
            bail!("Failed to create container for backend '{}' export", name);
        }
        let export_status = std::process::Command::new("sh")
            .args([
                "-c",
                &format!(
                    "docker export {} | gzip > {}",
                    container_name,
                    tmp_tar.to_string_lossy()
                ),
            ])
            .status()
            .context("Failed to export backend container")?;
        let _ = std::process::Command::new("docker")
            .args(["rm", "-f", &container_name])
            .output();
        if !export_status.success() {
            bail!("Failed to export docker image for backend '{}'", name);
        }

        // Upload image tar to API with progress
        let image_data = fs::read(&tmp_tar)
            .context(format!("Failed to read image tar for backend '{}'", name))?;
        let total = image_data.len();
        println!(
            "  Uploading image for backend '{}' ({:.1}MB)...",
            name,
            total as f64 / 1_048_576.0
        );

        let upload_url = format!(
            "{}/v1/projects/{}/images/{}",
            upload_base_url(&client.base_url),
            pid,
            name
        );
        let progress = ProgressReader::new(&image_data, total, &format!("  Uploading '{}'", name));
        let hash_header = image_id.as_deref().unwrap_or("");
        match ureq::put(&upload_url)
            .set("Authorization", &client.auth_header())
            .set("Content-Type", "application/octet-stream")
            .set("Content-Length", &total.to_string())
            .set("X-Image-Hash", hash_header)
            .send(progress)
        {
            Ok(_) => {
                println!();
            }
            Err(ureq::Error::Status(code, resp)) => {
                println!();
                let body = resp.into_string().unwrap_or_default();
                let err = format!("HTTP {}: {}", code, body);
                if !upload_landed_despite_error(&client, &pid, name, image_id.as_deref(), &err) {
                    bail!("Image upload failed for '{}' ({})", name, err);
                }
            }
            Err(ureq::Error::Transport(t)) => {
                println!();
                let err = t.to_string();
                if !upload_landed_despite_error(&client, &pid, name, image_id.as_deref(), &err) {
                    bail!("Image upload failed for '{}': {}", name, err);
                }
            }
        }

        // Clean up temp file
        let _ = fs::remove_file(&tmp_tar);

        // Build manifest
        let cmd = match get_docker_cmd(&image_tag) {
            Some(c) => Some(c),
            None => deploy.cmd.clone(),
        };
        backend_manifests.push(build_backend_manifest(
            name,
            &slug,
            &image_id,
            port,
            deploy,
            &merged_env,
            &cmd,
            &working_dir,
            app_config,
        ));

        println!("  Backend '{}' ready for deployment.", name);
    }

    // Docker apps (type: docker) — run a prebuilt image. devOnly ones are local
    // only; the rest deploy by pulling the image and reusing the same flat-rootfs
    // export/upload/manifest path as backends (the pipeline operates on a local
    // image tag, so a pulled image just skips the build step).
    for (name, app_config) in config.docker_apps() {
        if !app_config.deploys() {
            println!("  Skipping devOnly docker app '{}' (local dev only)", name);
            continue;
        }
        // `relay: true` on a Cloudflare project is no container: the relay is a
        // Durable Object of the project's own Worker (ssp-cf `RelayDo`), and the
        // frontend is built with its address below.
        if name == backend::RELAY_APP && config.relay_enabled() && platform == "cloudflare" {
            continue;
        }
        // --only: skip docker apps not in the selected subset.
        if let Some(ref f) = only_filter {
            if !f.contains(name) {
                println!("  Skipping docker app '{}' (not in --only)", name);
                continue;
            }
        }
        let image_ref = app_config
            .image
            .clone()
            .context(format!("Docker app '{}' is missing 'image'", name))?;
        let port = app_config.deploy_port();

        println!(
            "  Pulling image for docker app '{}' ({})...",
            name, image_ref
        );
        let pull_status = std::process::Command::new("docker")
            .args(["pull", "--platform", "linux/amd64", &image_ref])
            .stdout(std::process::Stdio::inherit())
            .stderr(std::process::Stdio::inherit())
            .status()
            .context(format!("Failed to docker pull for docker app '{}'", name))?;
        if !pull_status.success() {
            bail!("docker pull failed for docker app '{}'", name);
        }
        let image_tag = image_ref.clone();

        // Env: image Config.Env → SPKY_* base → user config (wins).
        let spky_vars = build_spky_cloud_vars(&config);
        let user_env = resolve_env_for_deploy(&app_config.env, config_dir, &mut client, &pid);
        let image_env = get_docker_env(&image_tag);
        let mut env_map = std::collections::BTreeMap::new();
        for entry in image_env
            .iter()
            .chain(spky_vars.iter())
            .chain(user_env.iter())
        {
            if let Some((k, v)) = entry.split_once('=') {
                env_map.insert(k.to_string(), v.to_string());
            }
        }
        let merged_env: Vec<String> = env_map
            .into_iter()
            .map(|(k, v)| format!("{}={}", k, v))
            .collect();
        let working_dir = get_docker_workdir(&image_tag);
        let image_id = get_docker_image_id(&image_tag);

        // Build registry, as for backends (pool and dedicated machine apps keep
        // the tarball their VMs download).
        if let (Some(reg), true) = (&registry, app_config.run_on.is_none()) {
            match push_to_registry(reg, &image_tag, &slug, name) {
                Ok((pull_ref, digest)) => {
                    let mut manifest = build_backend_manifest(
                        name,
                        &slug,
                        &image_id,
                        port,
                        &docker_app_deploy(app_config, port),
                        &merged_env,
                        &docker_app_cmd(app_config, &image_tag),
                        &working_dir,
                        app_config,
                    );
                    use_registry_image(&mut manifest, &pull_ref, &digest);
                    backend_manifests.push(manifest);
                    println!("  Docker app '{}' ready for deployment.", name);
                    continue;
                }
                Err(e) => println!(
                    "  Registry push failed for '{}' ({:#}); uploading a tarball instead.",
                    name, e
                ),
            }
        }

        if let Some(ref id) = image_id {
            if let Some(remote_hash) = get_remote_image_hash(&client, &pid, name) {
                if remote_hash == *id {
                    println!(
                        "  Image for docker app '{}' unchanged, skipping upload.",
                        name
                    );
                    let cmd = if app_config.args.is_empty() {
                        match get_docker_cmd(&image_tag) {
                            Some(c) => Some(c),
                            None => app_config.deploy.as_ref().and_then(|d| d.cmd.clone()),
                        }
                    } else {
                        Some(app_config.args.join(" "))
                    };
                    let deploy = app_config
                        .deploy
                        .clone()
                        .unwrap_or(backend::AppDeployConfig {
                            dockerfile: None,
                            context: None,
                            port: Some(port),
                            ports: None,
                            grpc_port: None,
                            resources: None,
                            expose: false,
                            healthcheck: None,
                            timeout: None,
                            timeout_overridable: None,
                            cmd: None,
                            build_args: None,
                            static_site: None,
                        });
                    backend_manifests.push(build_backend_manifest(
                        name,
                        &slug,
                        &image_id,
                        port,
                        &deploy,
                        &merged_env,
                        &cmd,
                        &working_dir,
                        app_config,
                    ));
                    println!("  Docker app '{}' ready for deployment.", name);
                    continue;
                }
            }
        }

        // Export flat rootfs and upload (mirrors the backend path).
        let tmp_tar = std::env::temp_dir().join(format!("sp00ky-{}-{}.tar.gz", slug, name));
        println!("  Exporting image for docker app '{}'...", name);
        let container_name = format!("sp00ky-export-{}-{}", slug, name);
        let _ = std::process::Command::new("docker")
            .args(["rm", "-f", &container_name])
            .output();
        let create_out = std::process::Command::new("docker")
            .args(["create", "--name", &container_name, &image_tag])
            .output()
            .context(format!(
                "Failed to create container for docker app '{}'",
                name
            ))?;
        if !create_out.status.success() {
            bail!(
                "Failed to create container for docker app '{}' export",
                name
            );
        }
        let export_status = std::process::Command::new("sh")
            .args([
                "-c",
                &format!(
                    "docker export {} | gzip > {}",
                    container_name,
                    tmp_tar.to_string_lossy()
                ),
            ])
            .status()
            .context("Failed to export docker-app container")?;
        let _ = std::process::Command::new("docker")
            .args(["rm", "-f", &container_name])
            .output();
        if !export_status.success() {
            bail!("Failed to export image for docker app '{}'", name);
        }

        let image_data = fs::read(&tmp_tar).context(format!(
            "Failed to read image tar for docker app '{}'",
            name
        ))?;
        let total = image_data.len();
        println!(
            "  Uploading image for docker app '{}' ({:.1}MB)...",
            name,
            total as f64 / 1_048_576.0
        );
        let upload_url = format!(
            "{}/v1/projects/{}/images/{}",
            upload_base_url(&client.base_url),
            pid,
            name
        );
        let progress = ProgressReader::new(&image_data, total, &format!("  Uploading '{}'", name));
        match ureq::put(&upload_url)
            .set("Authorization", &client.auth_header())
            .set("Content-Type", "application/octet-stream")
            .set("Content-Length", &total.to_string())
            .set("X-Image-Hash", image_id.as_deref().unwrap_or(""))
            .send(progress)
        {
            Ok(_) => {
                println!();
            }
            Err(ureq::Error::Status(code, resp)) => {
                println!();
                let err = format!("HTTP {}: {}", code, resp.into_string().unwrap_or_default());
                if !upload_landed_despite_error(&client, &pid, name, image_id.as_deref(), &err) {
                    bail!("Image upload failed for '{}' ({})", name, err);
                }
            }
            Err(ureq::Error::Transport(t)) => {
                println!();
                let err = t.to_string();
                if !upload_landed_despite_error(&client, &pid, name, image_id.as_deref(), &err) {
                    bail!("Image upload failed for '{}': {}", name, err);
                }
            }
        }
        let _ = fs::remove_file(&tmp_tar);

        // Manifest: image cmd, or the configured args as the container command.
        let cmd = if app_config.args.is_empty() {
            match get_docker_cmd(&image_tag) {
                Some(c) => Some(c),
                None => app_config.deploy.as_ref().and_then(|d| d.cmd.clone()),
            }
        } else {
            Some(app_config.args.join(" "))
        };
        let deploy = app_config
            .deploy
            .clone()
            .unwrap_or(backend::AppDeployConfig {
                dockerfile: None,
                context: None,
                port: Some(port),
                ports: None,
                grpc_port: None,
                resources: None,
                expose: false,
                healthcheck: None,
                timeout: None,
                timeout_overridable: None,
                cmd: None,
                build_args: None,
                static_site: None,
            });
        backend_manifests.push(build_backend_manifest(
            name,
            &slug,
            &image_id,
            port,
            &deploy,
            &merged_env,
            &cmd,
            &working_dir,
            app_config,
        ));
        println!("  Docker app '{}' ready for deployment.", name);
    }

    // Build SurrealDB manifest
    let resolved_surreal = config.resolved_surrealdb();
    let mut surrealdb_manifest = match resolved_surreal.hosting {
        HostingMode::Cloud => {
            let mut m = serde_json::json!({
                "hosting": "cloud",
                "namespace": resolved_surreal.namespace,
                "database": resolved_surreal.database,
            });
            // Pay as you go: the managed database's size. Omitted when unset,
            // so the cloud keeps its default (S) and VM deploys are unchanged.
            if let Some(size) = &resolved_surreal.size {
                m["size"] = serde_json::json!(size);
            }
            m
        }
        HostingMode::External => {
            use base64::Engine as _;
            // Resolve credentials — each is a literal or a `{ vault: KEY }`
            // reference — against the decrypted prod vault. Load the vault only
            // when at least one field actually references it.
            let needs_vault = resolved_surreal.username.vault_key().is_some()
                || resolved_surreal.password.vault_key().is_some()
                || resolved_surreal
                    .endpoint
                    .as_ref()
                    .and_then(|e| e.vault_key())
                    .is_some();
            let vault = if needs_vault {
                load_vault_map_for_deploy(&mut client, &pid, true)
            } else {
                std::collections::HashMap::new()
            };
            let endpoint = match &resolved_surreal.endpoint {
                Some(v) => Some(resolve_secret_value(v, &vault)?),
                None => None,
            };
            let username = resolve_secret_value(&resolved_surreal.username, &vault)?;
            let password = resolve_secret_value(&resolved_surreal.password, &vault)?;
            // Free/Cloudflare: the SSP Worker talks to the DB over HTTP-RPC and
            // needs a ready Authorization header value. Send `auth` = Basic
            // creds; the control plane stores it as surrealdb_auth.
            let auth = format!(
                "Basic {}",
                base64::engine::general_purpose::STANDARD
                    .encode(format!("{username}:{password}"))
            );
            serde_json::json!({
                "hosting": "external",
                "endpoint": endpoint,
                "namespace": resolved_surreal.namespace,
                "database": resolved_surreal.database,
                "auth": auth,
            })
        }
    };
    // Attach persistent bucket-storage provisioning when configured. The
    // spooky-cloud control plane (Go repo ~/dev/spooky-cloud) must read this,
    // provision a `sizeGB` volume on the SurrealDB server, and mount it at
    // `bucketPath` so `file:/buckets/<name>` bucket backends resolve to durable
    // storage. It must ALSO, on that SurrealDB server:
    //   - enable the `files` experimental cap
    //     (SURREAL_CAPS_ALLOW_EXPERIMENTAL=…,files), and
    //   - allowlist the mount path via SURREAL_BUCKET_FOLDER_ALLOWLIST=<bucketPath>
    //     — verified required: `--allow-all` alone yields "File access denied"
    //     and every bucket `put` fails without it.
    // Omitted when unset → byte-compatible with existing deploys.
    if let Some(gb) = config.bucket_storage_gb() {
        if let Some(obj) = surrealdb_manifest.as_object_mut() {
            obj.insert(
                "storage".to_string(),
                serde_json::json!({
                    "sizeGB": gb,
                    "bucketPath": crate::backend::BUCKET_VOLUME_PATH,
                }),
            );
        }
    }

    // Build and upload frontend if configured
    let mut frontend_manifest: Option<serde_json::Value> = None;
    let frontend_selected = config
        .frontend()
        .map(|(n, _)| only_filter.as_ref().map_or(true, |f| f.contains(n)))
        .unwrap_or(false);
    if !frontend_selected {
        if let Some((n, _)) = config.frontend() {
            if only_filter.is_some() {
                println!("  Skipping frontend '{}' (not in --only)", n);
            }
        }
    }
    if let Some((frontend_name, frontend_app)) = config.frontend().filter(|_| frontend_selected) {
        if platform == "cloudflare" {
        // Cloudflare: static SPA on Workers Static Assets. Bake the SurrealDB
        // endpoint the SPA connects to directly. No manifest: the control
        // plane's Cloudflare deploy path publishes the uploaded assets.
        //
        // `hosting: cloud` on pay as you go is the project's own database,
        // which the cloud runs at `{slug}-db` like a VM project's, in the
        // namespace and database the manifest asks for. On the retired free
        // plan it is the shared DB, in the namespace named after the slug (the
        // control plane enforces that, whatever namespace the manifest
        // carries), database `main`.
        let hosted_db = matches!(resolved_surreal.hosting, HostingMode::Cloud);
        let own_db = hosted_db && has_own_cloud_db(project["plan"].as_str().unwrap_or(""));
        let manifest_str = |k: &str| {
            surrealdb_manifest.get(k).and_then(|v| v.as_str()).map(|s| s.to_string())
        };
        let (db_endpoint, db_ns, db_db) = if own_db {
            (
                derive_db_ws_endpoint(&client.base_url, &slug),
                manifest_str("namespace"),
                manifest_str("database"),
            )
        } else if hosted_db {
            (
                derive_cf_shared_db_url(&client.base_url),
                Some(slug.clone()),
                Some("main".to_string()),
            )
        } else {
            (manifest_str("endpoint"), manifest_str("namespace"), manifest_str("database"))
        };
        let files_endpoint = derive_cf_ssp_url(&client.base_url, &slug);
        let relay_endpoint = config
            .relay_enabled()
            .then(|| derive_cf_relay_url(&client.base_url, &slug))
            .flatten();
        deploy_static_frontend_cloudflare(
            &client,
            &pid,
            &slug,
            frontend_name,
            frontend_app,
            config_dir,
            db_endpoint.as_deref(),
            db_ns.as_deref(),
            db_db.as_deref(),
            files_endpoint.as_deref(),
            relay_endpoint.as_deref(),
        )?;
        } else {
        let frontend_deploy = frontend_app
            .deploy
            .as_ref()
            .context("Frontend app is missing 'deploy' configuration")?;
        let dockerfile = frontend_deploy
            .dockerfile
            .as_deref()
            .context("Frontend app deploy is missing 'dockerfile'")?;
        let dockerfile_path = config_dir.join(dockerfile);

        if !dockerfile_path.exists() {
            bail!(
                "Frontend Dockerfile not found: {}",
                dockerfile_path.display()
            );
        }

        let context_dir = match &frontend_deploy.context {
            Some(ctx) => config_dir.join(ctx),
            None => config_dir.to_path_buf(),
        };
        let image_tag = format!("sp00ky-frontend-{}:deploy", slug);
        let port = frontend_app.deploy_port();

        // Auto-compute the SurrealDB WebSocket endpoint for the frontend
        let db_ws_endpoint = derive_db_ws_endpoint(&client.base_url, &slug);

        // Resolve env vars: (merged_env is built after the docker build so
        // the image's Config.Env can be seeded first — see below.)
        warn_frontend_vault_no_whitelist_deploy(frontend_name, &frontend_app.env);
        let spky_vars = build_spky_cloud_vars(&config);
        let user_env = resolve_env_for_deploy(&frontend_app.env, config_dir, &mut client, &pid);

        println!("  Building frontend image ('{}')...", frontend_name);
        let mut build_args = vec![
            "build".to_string(),
            "--no-cache".to_string(),
            "--platform".to_string(),
            "linux/amd64".to_string(),
            "-t".to_string(),
            image_tag.clone(),
            "-f".to_string(),
            dockerfile_path.to_string_lossy().to_string(),
        ];
        if let Some(ref endpoint) = db_ws_endpoint {
            build_args.push("--build-arg".to_string());
            build_args.push(format!("VITE_DB_ENDPOINT={}", endpoint));
            println!("  DB endpoint: {}", endpoint);
        }
        // `relay: true`: the address the client's `channels.relay` connects
        // to. Before the user's env, so a value of theirs wins.
        if config.relay_enabled() && platform != "cloudflare" {
            if let Some(endpoint) = derive_relay_ws_endpoint(&client.base_url, &slug) {
                build_args.push("--build-arg".to_string());
                build_args.push(format!("VITE_SPKY_RELAY_URL={}", endpoint));
                println!("  Relay endpoint: {}", endpoint);
            }
        }
        // Frontend env (sp00ky.yml env.vault whitelist, e.g. VITE_GOOGLE_CLIENT_ID,
        // VITE_TWITCH_CLIENT_ID) must reach the build as --build-arg: a static SPA
        // bakes import.meta.env at `vite build` time, so runtime container env is
        // useless. Mirror the git-linked builder (spooky-cloud internal/linking).
        // VITE_DB_ENDPOINT is auto-derived above; skip a vault duplicate so it wins.
        for kv in &user_env {
            if let Some((k, _)) = kv.split_once('=') {
                if k == "VITE_DB_ENDPOINT" {
                    continue;
                }
                build_args.push("--build-arg".to_string());
                build_args.push(kv.clone());
            }
        }
        // Explicit deploy.build_args (build-time only, resolved incl. vault). Applied
        // after env so they win on key clash. Never enters runtime env.
        for kv in resolve_env_for_deploy(&frontend_deploy.build_args, config_dir, &mut client, &pid) {
            build_args.push("--build-arg".to_string());
            build_args.push(kv);
        }
        build_args.push(context_dir.to_string_lossy().to_string());

        let build_status = std::process::Command::new("docker")
            .args(&build_args)
            .stdout(std::process::Stdio::inherit())
            .stderr(std::process::Stdio::inherit())
            .status()
            .context("Failed to run docker build for frontend")?;

        if !build_status.success() {
            bail!("Docker build failed for frontend");
        }

        // Now that the image is built, merge the env in priority order:
        // image Config.Env → SPKY → user (user wins on conflicts).
        let image_env = get_docker_env(&image_tag);
        let mut env_map = std::collections::BTreeMap::new();
        for entry in &image_env {
            if let Some((k, v)) = entry.split_once('=') {
                env_map.insert(k.to_string(), v.to_string());
            }
        }
        for entry in &spky_vars {
            if let Some((k, v)) = entry.split_once('=') {
                env_map.insert(k.to_string(), v.to_string());
            }
        }
        for entry in &user_env {
            if let Some((k, v)) = entry.split_once('=') {
                env_map.insert(k.to_string(), v.to_string());
            }
        }
        let merged_env: Vec<String> = env_map
            .into_iter()
            .map(|(k, v)| format!("{}={}", k, v))
            .collect();
        let working_dir = get_docker_workdir(&image_tag);

        // Check if frontend image changed since last deploy
        let frontend_image_id = get_docker_image_id(&image_tag);
        let frontend_unchanged = frontend_image_id
            .as_ref()
            .and_then(|id| get_remote_image_hash(&client, &pid, "frontend").map(|h| h == *id))
            .unwrap_or(false);

        let resources =
            frontend_deploy
                .resources
                .clone()
                .unwrap_or(backend::BackendDeployResources {
                    vcpus: 1,
                    memory: 512,
                    disk: 5,
                });

        // Build registry: push the frontend image and run it by digest.
        let mut pushed_frontend = false;
        if let Some(reg) = &registry {
            match push_to_registry(reg, &image_tag, &slug, frontend_name) {
                Ok((pull_ref, digest)) => {
                    let cmd = match get_docker_cmd(&image_tag) {
                        Some(c) => Some(c),
                        None => frontend_deploy.cmd.clone(),
                    };
                    let mut manifest = build_frontend_manifest(
                        frontend_name,
                        &slug,
                        &frontend_image_id,
                        port,
                        &resources,
                        &merged_env,
                        &cmd,
                        &working_dir,
                    );
                    use_registry_image(&mut manifest, &pull_ref, &digest);
                    frontend_manifest = Some(manifest);
                    pushed_frontend = true;
                    println!("  Frontend ready for deployment.");
                }
                Err(e) => println!(
                    "  Registry push failed for the frontend ({:#}); uploading a tarball instead.",
                    e
                ),
            }
        }
        if pushed_frontend {
            // Pushed above; nothing to upload.
        } else if frontend_unchanged {
            println!("  Frontend image unchanged, skipping upload.");
            let cmd = match get_docker_cmd(&image_tag) {
                Some(c) => Some(c),
                None => frontend_deploy.cmd.clone(),
            };
            frontend_manifest = Some(build_frontend_manifest(
                frontend_name,
                &slug,
                &frontend_image_id,
                port,
                &resources,
                &merged_env,
                &cmd,
                &working_dir,
            ));
        } else {
            let tmp_tar = std::env::temp_dir().join(format!("sp00ky-{}-frontend.tar.gz", slug));
            println!("  Exporting frontend image...");
            let container_name = format!("sp00ky-export-{}", slug);
            let _ = std::process::Command::new("docker")
                .args(["rm", "-f", &container_name])
                .output();
            let create_status = std::process::Command::new("docker")
                .args(["create", "--name", &container_name, &image_tag])
                .output()
                .context("Failed to create container for export")?;
            if !create_status.status.success() {
                bail!("Failed to create container for frontend export");
            }
            let export_status = std::process::Command::new("sh")
                .args([
                    "-c",
                    &format!(
                        "docker export {} | gzip > {}",
                        container_name,
                        tmp_tar.to_string_lossy()
                    ),
                ])
                .status()
                .context("Failed to export frontend container")?;
            let _ = std::process::Command::new("docker")
                .args(["rm", "-f", &container_name])
                .output();
            if !export_status.success() {
                bail!("Failed to export frontend container");
            }

            let image_data = fs::read(&tmp_tar).context("Failed to read frontend image tar")?;
            let total = image_data.len();
            println!(
                "  Uploading frontend image ({:.1}MB)...",
                total as f64 / 1_048_576.0
            );
            let upload_url = format!(
                "{}/v1/projects/{}/images/frontend",
                upload_base_url(&client.base_url),
                pid
            );
            let progress = ProgressReader::new(&image_data, total, "  Uploading frontend");
            let hash_header = frontend_image_id.as_deref().unwrap_or("");
            match ureq::put(&upload_url)
                .set("Authorization", &client.auth_header())
                .set("Content-Type", "application/octet-stream")
                .set("Content-Length", &total.to_string())
                .set("X-Image-Hash", hash_header)
                .send(progress)
            {
                Ok(_) => {
                    println!();
                }
                Err(ureq::Error::Status(code, resp)) => {
                    println!();
                    let body = resp.into_string().unwrap_or_default();
                    let err = format!("HTTP {}: {}", code, body);
                    if !upload_landed_despite_error(&client, &pid, "frontend", frontend_image_id.as_deref(), &err) {
                        bail!("Frontend image upload failed ({})", err);
                    }
                }
                Err(ureq::Error::Transport(t)) => {
                    println!();
                    let err = t.to_string();
                    if !upload_landed_despite_error(&client, &pid, "frontend", frontend_image_id.as_deref(), &err) {
                        bail!("Frontend image upload failed: {}", err);
                    }
                }
            }
            let _ = fs::remove_file(&tmp_tar);

            let cmd = match get_docker_cmd(&image_tag) {
                Some(c) => Some(c),
                None => frontend_deploy.cmd.clone(),
            };
            frontend_manifest = Some(build_frontend_manifest(
                frontend_name,
                &slug,
                &frontend_image_id,
                port,
                &resources,
                &merged_env,
                &cmd,
                &working_dir,
            ));

            println!("  Frontend ready for deployment.");
        } // end else (frontend changed)
        } // end else (non-cloudflare docker frontend)
    }

    let ssp_count = config.deployment.as_ref().and_then(|d| d.ssp_count);

    // Cloud-side `RUST_LOG` for the scheduler + SSP containers. Only sent
    // when sp00ky.yml has `logLevel:` (or its `cloud:` sub-key) set —
    // otherwise omit so the cloud control plane keeps the previous setting
    // (or its `info` default). Persists across deploys via
    // `projects.config.log_level` server-side.
    let cloud_log_level = config
        .log_level
        .as_ref()
        .and_then(|c| c.resolved(DeployEnv::Cloud));

    // Free (Cloudflare): assemble SPKY_JOB_CONFIG from outbox backends so the
    // SSP Worker can dispatch jobs to them (see `cloudflare_job_config`).
    let ssp_job_config = if platform == "cloudflare" {
        cloudflare_job_config(&config)
    } else {
        serde_json::Value::Null
    };

    // Per-role env for the infra containers (`deployment.env` in sp00ky.yml).
    // Omitted when unset so the control plane keeps the previous setting, the
    // same contract as `log_level` above.
    // `sync.transport` must reach the scheduler and SSP containers as
    // `SPKY_INGEST_TRANSPORT` (plus the retention the tail's gap check uses),
    // merged over the operator's own `deployment.env`. Under the default http
    // transport with no `deployment.env` the field stays omitted, so the
    // control plane keeps whatever it has (the historical contract).
    let mut infra_env_map = config
        .deployment
        .as_ref()
        .and_then(|d| d.env.clone())
        .unwrap_or_default();
    let sync = config.sync();
    // `impersonation.enabled` switches the mint route on in both containers.
    // Sent whenever it is on; when it is off it rides along only if the map is
    // sent anyway. A control plane that keeps an old "on" is harmless: the
    // disabled deploy removed the functions that are its only caller.
    let impersonation = config.impersonation();
    if sync.needs_infra_env() || impersonation.enabled() || !infra_env_map.is_empty() {
        for role in ["scheduler", "ssp"] {
            let entry = infra_env_map.entry(role.to_string()).or_default();
            for (k, v) in sync.infra_env().into_iter().chain(impersonation.infra_env()) {
                entry.entry(k).or_insert(v);
            }
        }
    }
    let infra_env = if infra_env_map.is_empty() {
        None
    } else {
        Some(serde_json::json!(infra_env_map))
    };

    // Kept for the machine pool rows written after the infra phase: the manifests
    // themselves are moved into the request body below.
    let pool_manifests: Vec<serde_json::Value> = backend_manifests
        .iter()
        .filter(|m| m.get("run_on").and_then(|r| r.get("pool")).is_some())
        .cloned()
        .collect();

    let r2_buckets = crate::bucket::r2_bucket_names(&config, config_dir);
    if !r2_buckets.is_empty() && platform != "cloudflare" {
        crate::ui::warn(format!(
            "Bucket(s) {} use the r2 backend, which only a Cloudflare project's SSP \
             serves; on a VM plan use a file backend with deployment.storage.sizeGB.",
            r2_buckets.join(", ")
        ));
    }
    let mut deploy_body = serde_json::json!({
        // Machine pools: ceilings and machine shapes, enforced control-plane side.
        // An older control plane simply ignores the key.
        "pools": crate::pool_config::cloud_pool_manifests(&config),
        // Dedicated machines: shape and the backend on each. Sent on every
        // deploy; a partial one leaves what the last full deploy stored.
        "machines": crate::pool_config::cloud_machine_manifests(&config),
        "infra_env": infra_env,
        "surrealdb": surrealdb_manifest,
        "backends": backend_manifests,
        "external_backends": external_backends,
        "frontend": frontend_manifest,
        "ssp_count": ssp_count,
        "log_level": cloud_log_level,
        "upgrade_infra": upgrade,
        // `version:` as the control plane should enforce it: role -> exact tag,
        // `newest` or `any`. A control plane that predates the key ignores it
        // and keeps running the floating channel tag.
        "infra_version": infra_version,
        "clean": clean,
        "ssp_job_config": ssp_job_config,
        // Free plan: the app's refMode must reach the SSP Worker so its ref mode
        // matches the client's — a mismatch wedges cross-session sync.
        "ref_mode": config.resolved_ref_mode().as_str(),
        // Same contract as `ref_mode`, and the same failure when it is missing.
        // The SSP decides which `_00_list_ref*` table an anonymous
        // registration writes to; the client decides which one it reads. This
        // key reached only `spky dev`, so a cloud tenant that set
        // `anonymousLiveQueries: true` had its client reading
        // `_00_list_ref_anon` while the SSP kept writing the global
        // `_00_list_ref` — signed-out sessions got no rows and no realtime, with
        // nothing logged on either side.
        "anonymous_live_queries": config.resolved_anonymous_live_queries(),
        // `BACKEND "r2"` buckets: the control plane binds an R2 bucket to the
        // SSP Worker (`SPKY_FILES`), which serves their files.
        "r2_buckets": r2_buckets,
        // Partial deploy: control plane merges these apps over the previous
        // deployment instead of treating them as the complete desired set.
        "partial": is_partial,
    });
    // Free plan: Worker backends the SSP Worker loads (code uploaded above by
    // hash). Omitted when there are none, so a control plane that predates
    // them sees the body it always did.
    if !worker_backends.is_empty() {
        deploy_body["worker_backends"] = serde_json::json!(worker_backends);
    }

    // The body carries every backend's env with vault values resolved, so it
    // never goes to stdout (terminal scrollback, CI logs). A debugging dump is
    // opt-in and goes to stderr.
    if std::env::var_os("SPKY_DEBUG_DEPLOY_BODY").is_some() {
        eprintln!("deploy body: {}", deploy_body);
    }
    let resp = client.post(&format!("/v1/projects/{}/deploy", pid), &deploy_body)?;

    let deployment: serde_json::Value = resp.into_json().context("Failed to parse response")?;
    let version = deployment["version"].as_u64().unwrap_or(0);
    report.deployment_id = id_string(&deployment["id"]).or_else(|| Some(version.to_string()));

    println!(
        "  Deployment v{} created. Waiting for provisioning...",
        version
    );
    print_version_outcome(&deployment["infra_version"], !infra_version.is_empty());
    println!();

    // Phase 1: Stream events until infra is ready (migrating state)
    let phase1_raw = stream_deployment_events(
        &client,
        &pid,
        &["migrating", "running", "failed", "destroyed"],
    )?;
    let (phase1_status, phase1_error) = if let Some((s, e)) = phase1_raw.split_once('|') {
        (s.to_string(), Some(e.to_string()))
    } else {
        (phase1_raw, None)
    };

    match phase1_status.as_str() {
        "migrating" => {
            println!();
            println!("  ▸ Infrastructure ready. Running migrations...");

            // Get the SurrealDB URL from deployment status
            if let Ok(status_resp) = client.get(&format!("/v1/projects/{}/deployment", pid)) {
                if let Ok(status_data) = status_resp.into_json::<serde_json::Value>() {
                    if let Some(db_url) = status_data["urls"]["surrealdb"].as_str() {
                        // Wait for SurrealDB to be reachable via public URL. A
                        // freshly re-provisioned DB VM's public URL routing/TLS
                        // can lag well past a minute, so wait on a deadline
                        // (default 5 min, SPKY_DB_READY_TIMEOUT_SECS) rather than
                        // a fixed 30 attempts — otherwise real pending migrations
                        // get silently skipped on a slow-to-warm VM. Any HTTP
                        // response (even an auth error) means reachable; only a
                        // connect/timeout error keeps us waiting.
                        print!("  ▸ Connecting to SurrealDB");
                        let _ = std::io::Write::flush(&mut std::io::stdout());
                        let mut db_ready = false;
                        let deadline = std::time::Instant::now() + db_ready_timeout();
                        while std::time::Instant::now() < deadline {
                            // Bounded per-probe timeout: without it a half-open
                            // connection blocks this check forever.
                            let check = ureq::post(&format!("{}/sql", db_url))
                                .set("Accept", "application/json")
                                .timeout(Duration::from_secs(8))
                                .send_string("INFO FOR KV;");
                            if check.is_ok() {
                                db_ready = true;
                                break;
                            }
                            print!(".");
                            let _ = std::io::Write::flush(&mut std::io::stdout());
                            thread::sleep(Duration::from_secs(2));
                        }
                        println!();

                        if !db_ready {
                            println!(
                                "  ▸ WARNING: SurrealDB not reachable at {} after {}s — \
                                 pending migrations were NOT applied. Run `spky migrate prod` \
                                 once the database is up (raise the wait with \
                                 SPKY_DB_READY_TIMEOUT_SECS).",
                                db_url,
                                db_ready_timeout().as_secs()
                            );
                        } else {
                            let resolved = config.resolved_surrealdb();
                            // Use the auto-generated password from the deployment status
                            let db_password =
                                status_data["surrealdb_password"].as_str().unwrap_or("");
                            let schema = config.resolved_schema();
                            let config_dir =
                                config_path.parent().unwrap_or(std::path::Path::new("."));
                            let migrations_dir = config_dir.join(&schema.migrations);

                            // Apply user migrations via migration engine
                            if migrations_dir.exists() {
                                let ctx = crate::migration::MigrationContext {
                                    environment: crate::migration::MigrationEnvironment::Production,
                                    project_dir: config_dir.to_path_buf(),
                                    migrations_dir: migrations_dir.clone(),
                                    url: db_url.to_string(),
                                    namespace: resolved.namespace.clone(),
                                    database: resolved.database.clone(),
                                    username: "root".to_string(),
                                    password: db_password.to_string(),
                                    auth_namespace: None,
                                    surrealkit_binary: config.resolved_surrealkit_binary(),
                                    internal_schema: None,
                                    remote_functions: None,
                                    secrets: Some(load_vault_secrets_for_prod()),
                                };
                                match crate::migration::create_engine(ctx).and_then(|e| e.apply()) {
                                    Ok(_) => println!("  ▸ Migrations complete."),
                                    Err(e) => println!("  ▸ Migration warning: {:?}", e),
                                }
                            } else {
                                println!("  ▸ No migrations directory found, skipping.");
                            }

                            schema_failures = apply_remote_fns_and_internal_schema(
                                db_url,
                                db_password,
                                &status_data,
                                &config,
                                config_path.as_path(),
                                &mut client,
                                &pid,
                                &pool_manifests,
                            );
                        }
                    }
                }
            }

            // Phase 2: Finalize deployment (triggers SSP + scheduler + app VM provisioning)
            println!("  ▸ Deploying applications...");
            client.post(
                &format!("/v1/projects/{}/deploy/finalize", pid),
                &serde_json::json!({}),
            )?;

            // Stream events until fully running
            let phase2_raw =
                stream_deployment_events(&client, &pid, &["running", "failed", "destroyed"])?;
            let (phase2_status, phase2_error) = if let Some((s, e)) = phase2_raw.split_once('|') {
                (s.to_string(), Some(e.to_string()))
            } else {
                (phase2_raw, None)
            };
            match phase2_status.as_str() {
                "running" => {
                    println!();
                    println!("  Deployment is running!");

                    if let Ok(status_resp) = client.get(&format!("/v1/projects/{}/deployment", pid))
                    {
                        if let Ok(status) = status_resp.into_json::<serde_json::Value>() {
                            print_deployment_details(&status);
                            report.record_urls(&status, config.frontend().map(|(n, _)| n));

                            // Data-plane gate: the Phase-1 function apply ran
                            // before the scheduler existed, so confirm now that
                            // the scheduler is up that SurrealDB can actually
                            // reach it via the baked endpoint. Re-apply once if
                            // not (defense-in-depth against a stale endpoint),
                            // then surface a clear, actionable warning.
                            if let Some(db_url) = status["urls"]["surrealdb"].as_str() {
                                let resolved = config.resolved_surrealdb();
                                if verify_data_plane(
                                    db_url,
                                    &resolved.namespace,
                                    &resolved.database,
                                )
                                .is_ok()
                                {
                                    println!("  ▸ Data plane healthy (/spooky responds).");
                                } else {
                                    println!("  ▸ Data plane not responding; re-applying remote functions...");
                                    let db_password =
                                        status["surrealdb_password"].as_str().unwrap_or("");
                                    let reapply = apply_remote_fns_and_internal_schema(
                                        db_url,
                                        db_password,
                                        &status,
                                        &config,
                                        config_path.as_path(),
                                        &mut client,
                                        &pid,
                                        &pool_manifests,
                                    );
                                    if !reapply.is_empty() {
                                        schema_failures = reapply;
                                    }
                                    if let Err(e) = verify_data_plane(
                                        db_url,
                                        &resolved.namespace,
                                        &resolved.database,
                                    ) {
                                        println!("  ▸ WARNING: SurrealDB '/spooky' still not responding ({e}).");
                                        println!("    The app may hang on \"Loading database…\". Verify the scheduler is running:");
                                        println!(
                                            "      {}/api/{}/{}/spooky",
                                            db_url.trim_end_matches('/'),
                                            resolved.namespace,
                                            resolved.database
                                        );
                                    } else {
                                        println!("  ▸ Data plane healthy after re-apply.");
                                    }
                                }

                                // Announce the deployed frontend to running
                                // clients: UPSERT its `_00_app_release` row with
                                // the version from the app's package.json. SDK
                                // hooks (useAppRelease) compare against the
                                // running build and offer a reload — mandatory
                                // reloads immediately, cache_bust clears SW
                                // caches on that reload.
                                if frontend_selected {
                                    if let Some((frontend_name, frontend_app)) = config.frontend() {
                                        let db_password = status["surrealdb_password"]
                                            .as_str()
                                            .unwrap_or("");
                                        let surreal_client = if db_password.is_empty() {
                                            crate::surreal_client::SurrealClient::new_unauthenticated(
                                                db_url,
                                                &resolved.namespace,
                                                &resolved.database,
                                            )
                                        } else {
                                            crate::surreal_client::SurrealClient::new(
                                                db_url,
                                                &resolved.namespace,
                                                &resolved.database,
                                                "root",
                                                db_password,
                                            )
                                        };
                                        match frontend_package_version(config_dir, frontend_app) {
                                            Some(version) => {
                                                write_query_allowlist_rows(
                                                    &surreal_client,
                                                    &config,
                                                    config_dir,
                                                    &version,
                                                )?;
                                                write_app_release_row(
                                                    &surreal_client,
                                                    frontend_name,
                                                    &version,
                                                    cache_bust,
                                                    mandatory,
                                                )
                                            }
                                            None => println!(
                                                "  ▸ Warning: no versioned package.json found for frontend '{}'; release row not updated.",
                                                frontend_name
                                            ),
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                "failed" => {
                    let detail = phase2_error.as_deref().unwrap_or("unknown error");
                    bail!("Deployment failed: {}", detail);
                }
                _ => bail!("Deployment ended unexpectedly (status: {})", phase2_status),
            }
        }
        "running" => {
            // No migration phase (legacy or no infra VMs)
            println!();
            println!("  Deployment is running!");
            if let Ok(status_resp) = client.get(&format!("/v1/projects/{}/deployment", pid)) {
                if let Ok(status) = status_resp.into_json::<serde_json::Value>() {
                    print_deployment_details(&status);
                    report.record_urls(&status, config.frontend().map(|(n, _)| n));
                }
            }
        }
        "failed" => {
            let detail = phase1_error.as_deref().unwrap_or("unknown error");
            bail!("Deployment failed: {}", detail);
        }
        _ => bail!("Deployment ended unexpectedly (status: {})", phase1_status),
    }

    // Free (Cloudflare) projects have no CLI migrate phase — the schema is
    // applied out-of-band via the control-plane proxy. Push it automatically
    // now so a single `spky deploy` also lands the schema + reloads the node.
    if platform == "cloudflare" {
        println!();
        println!("Applying schema to the SSP node...");
        if let Err(e) = push_schema_inner(&mut client, &slug, &pid) {
            println!("  ▸ Warning: schema push failed: {} (run `spky push` to retry)", e);
            schema_failures.record("SSP node schema push", &e);
        }
    }

    // A schema that did not apply is a failed deploy, however healthy the
    // containers look. Reporting success here is what let a tenant run for
    // weeks on a stale internal schema, with the first symptom showing up in
    // the app instead of in this log.
    if !schema_failures.is_empty() {
        schema_failures.report("Deploy");
        bail!("deploy completed but the internal schema did not apply");
    }

    // The one line a person (or agent) needs: where the app is.
    if let Some(app) = &report.app_url {
        println!();
        println!("  App: {}", app);
    }

    // A preview's clock started with this deploy: say until when, and how to
    // keep it. The deadline is the one the control plane just set.
    if is_preview {
        report.preview_expires_at = fetch_project(&mut client, &slug)
            .ok()
            .flatten()
            .and_then(|p| p["preview"]["expires_at"].as_str().map(str::to_string));
        println!("{}", preview_footer(report.preview_expires_at.as_deref()));
    }

    // Phones in the room: a QR code of the app, for a person at a terminal.
    if let Some(app) = &report.app_url {
        if std::io::stdout().is_terminal() {
            if let Some(qr) = qr_lines(app) {
                println!();
                print!("{qr}");
            }
        }
    }

    Ok(())
}

/// The lines under a preview's `App:` line.
fn preview_footer(expires_at: Option<&str>) -> String {
    let until = expires_at
        .and_then(|t| chrono::DateTime::parse_from_rfc3339(t).ok())
        .map(|t| {
            let local = t.with_timezone(&chrono::Local);
            format!("until {} ", local.format("%H:%M"))
        })
        .unwrap_or_default();
    format!(
        "  Free preview: live {until}(2 hours), then asleep for 7 days.\n  Keep it, same URL and data: spky claim"
    )
}

/// The app's URL as a QR code in half-block characters, quiet zone included.
fn qr_lines(url: &str) -> Option<String> {
    use qrcode::render::unicode::Dense1x2;
    let code = qrcode::QrCode::new(url.as_bytes()).ok()?;
    let art = code
        .render::<Dense1x2>()
        .dark_color(Dense1x2::Light)
        .light_color(Dense1x2::Dark)
        .quiet_zone(true)
        .build();
    Some(art.lines().map(|l| format!("  {l}\n")).collect())
}

/// Say up front what `version:` will do to the scheduler and SSP, so a roll (or
/// the absence of one under `--upgrade`) is announced rather than discovered.
fn print_version_policy(policy: &std::collections::BTreeMap<String, String>, upgrade: bool) {
    use crate::backend::{classify_version, VersionPolicy};
    for role in ["scheduler", "ssp"] {
        let spec = policy.get(role).map(String::as_str).unwrap_or("");
        let line = match classify_version(spec) {
            Ok(VersionPolicy::Pinned(tag)) if upgrade => format!(
                "pinned to {tag} by sp00ky.yml (--upgrade does not move it; change `version:` instead)"
            ),
            Ok(VersionPolicy::Pinned(tag)) => format!("pinned to {tag}"),
            Ok(VersionPolicy::Track(channel)) => {
                format!("newest {channel} build (rolls when a newer one exists)")
            }
            Ok(VersionPolicy::Any) if upgrade => "upgrading to the newest build".to_string(),
            Ok(VersionPolicy::Any) => "unchanged (manual: `spky deploy --upgrade`)".to_string(),
            Err(_) => continue, // cloud_version_policy already rejected it
        };
        println!("  ▸ {role} version: {line}");
    }
}

/// Print what the control plane decided. `sent_policy` is whether the manifest
/// declared a `version:` at all: only then is a silent control plane worth a
/// warning, because only then is something being ignored.
fn print_version_outcome(report: &serde_json::Value, sent_policy: bool) {
    if report.is_null() {
        if sent_policy {
            println!(
                "  ▸ Warning: this control plane does not enforce `version:` yet; the scheduler and SSP keep their current images."
            );
        }
        return;
    }
    for note in report["notes"].as_array().into_iter().flatten() {
        if let Some(note) = note.as_str() {
            println!("  ▸ {note}");
        }
    }
}

/// Name the case where the deployed components do not all run the same release.
///
/// The table already prints every version, but reading skew off three columns is
/// a thing nobody does until something is broken. That is how a tenant ran an
/// SSP many releases behind its client for weeks: the server-side fix for a
/// permission that admitted no rows was published, the client picked it up, and
/// the SSP that actually evaluates permissions never moved — so analytics stayed
/// empty and every version reading in the deploy looked plausible.
///
/// Compares only what the components report about themselves; a component that
/// did not answer is listed as unknown rather than assumed to match.
/// The roles whose release must move together for the sync path to agree.
const CORE_ROLES: [&str; 2] = ["ssp", "scheduler"];

/// Outcome of the skew check, separated from printing so it can be tested.
#[derive(Debug, PartialEq)]
pub(crate) struct VersionSkew {
    /// (role, reported version) for every core role that answered.
    pub reported: Vec<(String, String)>,
    /// Core roles that did not report a version at all.
    pub unknown: Vec<String>,
    /// True when an UNPINNED role's version differs from the CLI's own. A role
    /// that sp00ky.yml pins is supposed to differ from the CLI, so it is judged
    /// against its pin instead (see `off_pin`).
    pub skewed: bool,
    /// Pinned roles not running their pin: (role, running, pinned).
    pub off_pin: Vec<(String, String, String)>,
}

/// Roles that sp00ky.yml pins to an exact release, role -> tag, read from the
/// deployment status (`infra_version.policy`). Only release-shaped pins are
/// kept: a one-off build tag ("pools-rc3") is not what the binary reports as
/// its version, so comparing the two would always cry wolf.
pub(crate) fn pinned_release_roles(
    status: &serde_json::Value,
) -> std::collections::HashMap<String, String> {
    use crate::backend::{classify_version, VersionPolicy};
    let mut out = std::collections::HashMap::new();
    for role in CORE_ROLES {
        let spec = status["infra_version"]["policy"][role].as_str().unwrap_or("");
        if let Ok(VersionPolicy::Pinned(tag)) = classify_version(spec) {
            if tag.starts_with(|c: char| c.is_ascii_digit()) {
                out.insert(role.to_string(), tag);
            }
        }
    }
    out
}

pub(crate) fn detect_version_skew(
    component_versions: &std::collections::HashMap<String, (String, String)>,
    cli_version: &str,
    pinned: &std::collections::HashMap<String, String>,
) -> VersionSkew {
    let mut reported: Vec<(String, String)> = Vec::new();
    let mut unknown: Vec<String> = Vec::new();
    for role in CORE_ROLES {
        match component_versions.get(role).map(|(v, _)| v.as_str()) {
            Some(v) if v != "-" && !v.is_empty() => {
                reported.push((role.to_string(), v.to_string()))
            }
            _ => unknown.push(role.to_string()),
        }
    }

    // Only compare what actually answered: an unreported role is called out
    // separately rather than counted as agreeing.
    let skewed = reported
        .iter()
        .any(|(role, v)| !pinned.contains_key(role) && v != cli_version);
    let off_pin = reported
        .iter()
        .filter_map(|(role, v)| {
            let pin = pinned.get(role)?;
            (v != pin).then(|| (role.clone(), v.clone(), pin.clone()))
        })
        .collect();

    VersionSkew { reported, unknown, skewed, off_pin }
}

fn report_version_skew(
    component_versions: &std::collections::HashMap<String, (String, String)>,
    pinned: &std::collections::HashMap<String, String>,
) {
    let cli_version = env!("CARGO_PKG_VERSION");
    let skew = detect_version_skew(component_versions, cli_version, pinned);

    if skew.skewed {
        println!();
        println!("  \x1b[33m▲ Version skew:\x1b[0m components are not on the same release.");
        println!("      {:<26} {}", "cli (this deploy's target)", cli_version);
        for (role, v) in &skew.reported {
            let marker = match pinned.get(role) {
                Some(_) => "  (pinned by sp00ky.yml)",
                None if v == cli_version => "",
                None => "  ← does not match",
            };
            println!("      {role:<26} {v}{marker}");
        }
        println!("    A server-side fix is only live once ssp + scheduler move too.");
        println!("    Run `spky deploy --upgrade` to bring them to {cli_version}.");
    }

    if !skew.off_pin.is_empty() {
        println!();
        println!("  \x1b[33m▲ Pinned version not running:\x1b[0m sp00ky.yml and the stack disagree.");
        for (role, running, pin) in &skew.off_pin {
            println!("      {role:<26} runs {running}, `version:` pins {pin}");
        }
        println!("    Run `spky deploy` (or push) to enforce the pin.");
    } else if !pinned.is_empty() && pinned.values().any(|pin| pin != cli_version) {
        // Not a problem, but worth one line: a pinned stack does not follow the
        // CLI, which is exactly what reads as "my upgrade did nothing".
        let mut pins: Vec<&String> = pinned.values().collect();
        pins.sort();
        pins.dedup();
        let pins: Vec<&str> = pins.into_iter().map(String::as_str).collect();
        println!();
        println!(
            "  ▸ Pinned to {} by sp00ky.yml (cli is {cli_version}). Change `version:` and deploy to move it.",
            pins.join(" / ")
        );
    }

    if !skew.unknown.is_empty() {
        println!();
        println!(
            "  \x1b[33m▲ Could not read the running version for: {}\x1b[0m",
            skew.unknown.join(", ")
        );
        println!("    Unknown is not the same as up to date — treat skew as possible.");
    }
}

#[cfg(test)]
mod version_skew_tests {
    use super::*;

    #[test]
    fn cf_ssp_url_follows_the_api_stage() {
        assert_eq!(
            derive_cf_ssp_url("https://api-stg.sp00ky.cloud", "threads-example").as_deref(),
            Some("https://threads-example.db.stg.spky.cloud")
        );
        assert_eq!(
            derive_cf_ssp_url("https://api.sp00ky.cloud/", "app").as_deref(),
            Some("https://app.db.spky.cloud")
        );
        assert_eq!(derive_cf_ssp_url("http://localhost:8080", "app"), None);
    }

    #[test]
    fn small_uploads_go_through_the_api_host_and_big_ones_direct() {
        if std::env::var_os("SP00KY_CLOUD_UPLOAD").is_some() {
            return;
        }
        let api = "https://api-stg.sp00ky.cloud";
        assert_eq!(upload_url_for(api, 11 * 1024 * 1024), api, "behind Cloudflare");
        assert_eq!(upload_url_for(api, EDGE_UPLOAD_MAX_BYTES), api);
        assert_eq!(
            upload_url_for(api, EDGE_UPLOAD_MAX_BYTES + 1),
            "https://upload.stg.spky.cloud",
            "over Cloudflare's 100 MB body cap"
        );
    }

    #[test]
    fn the_relay_endpoint_follows_the_api_host() {
        assert_eq!(
            derive_relay_ws_endpoint("https://api-stg.sp00ky.cloud", "demo").as_deref(),
            Some("wss://demo-spky-relay.stg.spky.cloud/room")
        );
        assert_eq!(
            derive_relay_ws_endpoint("https://api.sp00ky.cloud/", "demo").as_deref(),
            Some("wss://demo-spky-relay.spky.cloud/room")
        );
        assert_eq!(derive_relay_ws_endpoint("http://localhost:8080", "demo"), None);
    }

    #[test]
    fn a_cloudflare_projects_relay_is_its_worker_on_the_ssp_host() {
        assert_eq!(
            derive_cf_relay_url("https://api-stg.sp00ky.cloud", "mint-fox-7k2").as_deref(),
            Some("wss://mint-fox-7k2.db.stg.spky.cloud/room")
        );
        assert_eq!(
            derive_cf_relay_url("https://api.sp00ky.cloud/", "demo").as_deref(),
            Some("wss://demo.db.spky.cloud/room")
        );
        assert_eq!(derive_cf_relay_url("http://localhost:8080", "demo"), None);
    }

    #[test]
    fn deploy_report_reads_app_and_db_urls() {
        let mut r = DeployReport {
            slug: Some("demo".into()),
            deployment_id: Some("dep_1".into()),
            ..Default::default()
        };
        // Cloudflare: the control plane names the app and database URLs.
        r.record_urls(
            &serde_json::json!({
                "deployment": {"status": "running", "version": 3},
                "urls": {"app": "https://demo.sp00ky.app", "db": "wss://demo.db.sp00ky.app"}
            }),
            Some("web"),
        );
        assert_eq!(r.app_url.as_deref(), Some("https://demo.sp00ky.app"));
        assert_eq!(r.db_url.as_deref(), Some("wss://demo.db.sp00ky.app"));
        let v = r.to_json(1234, None);
        assert_eq!(v["slug"], "demo");
        assert_eq!(v["deployment_id"], "dep_1");
        assert_eq!(v["status"], "running");
        assert_eq!(v["duration_ms"], 1234);
        assert!(v.get("error").is_none());

        // VM: the frontend's own entry and urls.surrealdb.
        let mut r = DeployReport::default();
        r.record_urls(
            &serde_json::json!({
                "deployment": {"status": "running", "id": 7},
                "urls": {"web": "https://demo-web.sp00ky.cloud", "surrealdb": "https://demo-db.sp00ky.cloud"}
            }),
            Some("web"),
        );
        assert_eq!(r.app_url.as_deref(), Some("https://demo-web.sp00ky.cloud"));
        assert_eq!(r.db_url.as_deref(), Some("https://demo-db.sp00ky.cloud"));
        assert_eq!(r.deployment_id.as_deref(), Some("7"));

        // Not known yet: omitted, not null; a failure says so.
        let v = DeployReport::default().to_json(5, Some("boom"));
        assert!(v.get("app_url").is_none() && v.get("db_url").is_none());
        assert_eq!(v["status"], "failed");
        assert_eq!(v["error"], "boom");
    }

    #[test]
    fn a_preview_slug_goes_in_after_the_leading_comments() {
        let raw = "# yaml-language-server: $schema=x\nmode: singlenode\n# slug: my-project\n";
        assert_eq!(
            with_config_slug(raw, "mint-fox-7k2"),
            "# yaml-language-server: $schema=x\nslug: mint-fox-7k2\nmode: singlenode\n# slug: my-project\n"
        );
    }

    #[test]
    fn an_existing_slug_line_is_replaced_in_place() {
        let raw = "mode: singlenode\nslug: old\nschema: ./s\n";
        assert_eq!(with_config_slug(raw, "new"), "mode: singlenode\nslug: new\nschema: ./s\n");
    }

    #[test]
    fn a_slug_lands_in_a_file_with_no_settings() {
        assert_eq!(with_config_slug("# only", "a"), "# only\nslug: a\n");
        assert_eq!(with_config_slug("", "a"), "slug: a\n");
    }

    #[test]
    fn a_pending_sign_in_is_used_only_against_its_api_and_before_it_expires() {
        let p = PendingLogin {
            api: "https://a".into(),
            device_code: "d".into(),
            user_code: "U".into(),
            url: "https://a/v?code=U".into(),
            interval: 5,
            expires_at: 1000,
        };
        assert!(p.usable("https://a", 900));
        assert!(!p.usable("https://a", 990), "too close to its expiry to poll");
        assert!(!p.usable("https://b", 900), "another control plane does not know it");
    }

    #[test]
    fn the_deploy_json_carries_a_previews_deadline() {
        let r = DeployReport {
            slug: Some("mint-fox-7k2".into()),
            preview_expires_at: Some("2026-12-12T12:05:00Z".into()),
            ..Default::default()
        };
        let v = r.to_json(10, None);
        assert_eq!(v["preview"]["expires_at"], "2026-12-12T12:05:00Z");
        assert_eq!(v["preview"]["keep"], "spky claim");
        assert!(DeployReport::default().to_json(1, None).get("preview").is_none());
    }

    #[test]
    fn the_preview_footer_says_until_when_and_how_to_keep_it() {
        let f = preview_footer(Some("2026-12-12T12:05:00Z"));
        assert!(f.contains("live until ") && f.contains("spky claim"), "{f}");
        let f = preview_footer(None);
        assert!(f.contains("live (2 hours)") && f.contains("spky claim"), "{f}");
        assert!(!f.contains('\u{2014}'), "no em dashes");
    }

    #[test]
    fn the_app_url_renders_as_a_qr_code() {
        let qr = qr_lines("https://mint-fox-7k2.stg.spky.cloud").expect("a URL fits a QR code");
        assert!(qr.lines().count() > 10);
        assert!(qr.lines().all(|l| l.starts_with("  ")));
    }

    #[test]
    fn plans_map_to_their_platform() {
        assert_eq!(platform_for_plan("payg"), "cloudflare");
        assert_eq!(platform_for_plan("free"), "cloudflare");
        assert_eq!(platform_for_plan("starter"), "hetzner");
        assert_eq!(platform_for_plan("pro"), "hetzner");
        assert_eq!(platform_for_plan("preview"), "cloudflare");
        assert_eq!(PLAN_CHOICES[0].1, "preview", "the free preview is offered first");
        assert_eq!(PLAN_CHOICES[1].1, "payg", "then pay as you go");
        assert!(
            PLAN_CHOICES.iter().all(|(_, plan)| *plan != "starter"),
            "starter takes no new projects for now"
        );
    }

    #[test]
    fn only_free_projects_sign_in_with_the_shared_db_login() {
        let project = |plan: &str, platform: &str| serde_json::json!({ "plan": plan, "platform": platform });
        assert!(uses_shared_db_login(&project("free", "cloudflare")));
        assert!(!uses_shared_db_login(&project("payg", "cloudflare")));
        assert!(
            !uses_shared_db_login(&project("preview", "cloudflare")),
            "a preview has an XS database of its own"
        );
        assert!(!uses_shared_db_login(&project("starter", "hetzner")));
        // An older response without a plan still reads a Cloudflare project
        // as one on the shared DB, as before pay as you go.
        assert!(uses_shared_db_login(&serde_json::json!({ "platform": "cloudflare" })));
    }

    #[test]
    fn shared_free_db_url_follows_the_api_stage() {
        assert_eq!(
            derive_cf_shared_db_url("https://api-stg.sp00ky.cloud").as_deref(),
            Some("wss://surreal-free.stg.spky.cloud")
        );
        assert_eq!(
            derive_cf_shared_db_url("https://api.sp00ky.cloud/").as_deref(),
            Some("wss://surreal-free.spky.cloud")
        );
        assert_eq!(derive_cf_shared_db_url("http://localhost:8080"), None);
    }
    use std::collections::HashMap;

    fn versions(pairs: &[(&str, &str)]) -> HashMap<String, (String, String)> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), (v.to_string(), "running".to_string())))
            .collect()
    }

    #[test]
    fn no_skew_when_everything_matches() {
        let v = versions(&[("ssp", "1.2.3"), ("scheduler", "1.2.3")]);
        let skew = detect_version_skew(&v, "1.2.3", &HashMap::new());
        assert!(!skew.skewed);
        assert!(skew.unknown.is_empty());
    }

    #[test]
    fn flags_an_ssp_left_behind() {
        // The whitepawn case: client moved, the SSP that evaluates permissions
        // did not, so a server-side fix was never actually live.
        let v = versions(&[("ssp", "0.0.1-canary.168"), ("scheduler", "0.0.1-canary.168")]);
        let skew = detect_version_skew(&v, "0.0.1-canary.178", &HashMap::new());
        assert!(skew.skewed);
        assert_eq!(skew.reported.len(), 2);
    }

    #[test]
    fn flags_a_partial_upgrade() {
        let v = versions(&[("ssp", "1.2.3"), ("scheduler", "1.2.2")]);
        let skew = detect_version_skew(&v, "1.2.3", &HashMap::new());
        assert!(skew.skewed);
    }

    #[test]
    fn unknown_is_reported_but_is_not_skew_on_its_own() {
        let v = versions(&[("ssp", "1.2.3")]);
        let skew = detect_version_skew(&v, "1.2.3", &HashMap::new());
        assert!(!skew.skewed);
        assert_eq!(skew.unknown, vec!["scheduler".to_string()]);
    }

    fn pins(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect()
    }

    #[test]
    fn a_pinned_stack_behind_the_cli_is_not_skew() {
        // sp00ky.yml says .266 and the stack runs .266: that is the file being
        // enforced, not an upgrade someone forgot.
        let v = versions(&[("ssp", "0.0.1-canary.266"), ("scheduler", "0.0.1-canary.266")]);
        let p = pins(&[("ssp", "0.0.1-canary.266"), ("scheduler", "0.0.1-canary.266")]);
        let skew = detect_version_skew(&v, "0.0.1-canary.270", &p);
        assert!(!skew.skewed);
        assert!(skew.off_pin.is_empty());
    }

    #[test]
    fn flags_a_stack_that_left_its_pin() {
        // The case this exists for: upgraded by hand past what the repo declares.
        let v = versions(&[("ssp", "0.0.1-canary.270"), ("scheduler", "0.0.1-canary.266")]);
        let p = pins(&[("ssp", "0.0.1-canary.266"), ("scheduler", "0.0.1-canary.266")]);
        let skew = detect_version_skew(&v, "0.0.1-canary.270", &p);
        assert!(!skew.skewed);
        assert_eq!(
            skew.off_pin,
            vec![("ssp".to_string(), "0.0.1-canary.270".to_string(), "0.0.1-canary.266".to_string())]
        );
    }

    #[test]
    fn an_unpinned_role_is_still_judged_against_the_cli() {
        let v = versions(&[("ssp", "1.2.2"), ("scheduler", "1.2.2")]);
        let skew = detect_version_skew(&v, "1.2.3", &pins(&[("ssp", "1.2.2")]));
        assert!(skew.skewed);
        assert!(skew.off_pin.is_empty());
    }

    #[test]
    fn only_release_shaped_pins_are_compared() {
        let status = serde_json::json!({ "infra_version": { "policy": {
            "ssp": "pools-rc3", "scheduler": "v0.0.1-canary.270" } } });
        let p = pinned_release_roles(&status);
        assert_eq!(p, pins(&[("scheduler", "0.0.1-canary.270")]));
        let newest = serde_json::json!({ "infra_version": { "policy": { "ssp": "newest" } } });
        assert!(pinned_release_roles(&newest).is_empty());
        assert!(pinned_release_roles(&serde_json::json!({})).is_empty());
    }

    #[test]
    fn a_placeholder_version_counts_as_unknown() {
        // The control plane reports "-" for a component it cannot read; that
        // must not be compared as if it were a real release.
        let v = versions(&[("ssp", "-"), ("scheduler", "")]);
        let skew = detect_version_skew(&v, "1.2.3", &HashMap::new());
        assert!(!skew.skewed);
        assert_eq!(skew.unknown.len(), 2);
    }
}

/// Get the Docker image ID (SHA digest) for a given tag.
fn get_docker_image_id(tag: &str) -> Option<String> {
    let output = std::process::Command::new("docker")
        .args(["inspect", "--format", "{{.Id}}", tag])
        .output()
        .ok()?;
    if output.status.success() {
        Some(String::from_utf8_lossy(&output.stdout).trim().to_string())
    } else {
        None
    }
}

/// Extract the CMD from a Docker image as a shell command string.
/// Return the image's Config.WorkingDir (empty string if unset) — needed
/// by the Docker runtime because `docker import` strips image metadata,
/// so we have to re-apply the WORKDIR at container-create time.
fn get_docker_workdir(tag: &str) -> Option<String> {
    let out = std::process::Command::new("docker")
        .args(["inspect", "--format", "{{.Config.WorkingDir}}", tag])
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let s = String::from_utf8_lossy(&out.stdout).trim().to_string();
    if s.is_empty() {
        None
    } else {
        Some(s)
    }
}

/// Return the image's Config.Env as individual KEY=VAL strings — needed
/// because `docker import` drops them and the user's backend often
/// depends on PATH, NODE_ENV, LANG, virtualenv paths, etc. inherited
/// from the base image.
fn get_docker_env(tag: &str) -> Vec<String> {
    let out = match std::process::Command::new("docker")
        .args(["inspect", "--format", "{{json .Config.Env}}", tag])
        .output()
    {
        Ok(o) if o.status.success() => o,
        _ => return Vec::new(),
    };
    let raw = String::from_utf8_lossy(&out.stdout).trim().to_string();
    serde_json::from_str::<Vec<String>>(&raw).unwrap_or_default()
}

fn get_docker_cmd(tag: &str) -> Option<String> {
    // Combine Entrypoint and Cmd the way Docker itself would when running
    // the container. Many base images (nginx, python, node) rely on
    // ENTRYPOINT + CMD — capturing only Cmd drops the actual startup
    // binary and the deployed container fails with "no command specified".
    let inspect = |field: &str| -> Option<Vec<String>> {
        let out = std::process::Command::new("docker")
            .args([
                "inspect",
                "--format",
                &format!("{{{{json .Config.{}}}}}", field),
                tag,
            ])
            .output()
            .ok()?;
        if !out.status.success() {
            return None;
        }
        let raw = String::from_utf8_lossy(&out.stdout).trim().to_string();
        serde_json::from_str::<Vec<String>>(&raw).ok()
    };

    let entrypoint = inspect("Entrypoint").unwrap_or_default();
    let cmd = inspect("Cmd").unwrap_or_default();
    let mut parts: Vec<String> = Vec::new();
    parts.extend(entrypoint);
    parts.extend(cmd);
    if parts.is_empty() {
        return None;
    }
    // Shell-quote arguments that contain spaces or special chars
    // e.g. ["nginx", "-g", "daemon off;"] → "nginx -g 'daemon off;'"
    let quoted: Vec<String> = parts
        .iter()
        .map(|p| {
            if p.contains(' ') || p.contains(';') || p.contains('\'') || p.contains('"') {
                format!("'{}'", p.replace('\'', "'\\''"))
            } else {
                p.clone()
            }
        })
        .collect();
    Some(quoted.join(" "))
}

/// Decide whether a failed image upload actually landed.
///
/// The upload goes through the edge proxy, which gives up on a request that
/// has produced no response bytes for 100 s. A large image on a slow uplink
/// takes longer than that to *send*, so the proxy answers 502 (or drops the
/// socket: "Broken pipe") while the origin is still reading the body, stores
/// it, and logs a 200 nobody saw. The control plane writes the image's `hash`
/// file only after the body was read to completion, so a remote hash equal to
/// the one we just sent is proof the upload succeeded, and the deploy can go
/// on instead of failing after a full rebuild and a five-minute upload.
fn upload_landed_despite_error(
    client: &CloudClient,
    pid: &str,
    image_name: &str,
    local_hash: Option<&str>,
    error: &str,
) -> bool {
    let Some(local) = local_hash.filter(|h| !h.is_empty()) else {
        return false;
    };
    match get_remote_image_hash(client, pid, image_name) {
        Some(remote) if remote == local => {
            println!(
                "  ▸ Upload of '{}' reported an error ({}), but the server holds this exact image; continuing.",
                image_name, error
            );
            true
        }
        _ => false,
    }
}

/// Get the remote image hash from the API.
/// A project's build registry on Sp00ky Cloud. Images are pushed there, only
/// the layers the registry does not have yet, instead of being exported and
/// uploaded as a whole rootfs tarball on every change.
struct RegistryTarget {
    /// Where `docker push` goes, e.g. `reg-d196f3a82077.stg.spky.cloud`.
    push_host: String,
    /// How the control plane's runtime names the same registry, e.g.
    /// `127.0.0.1:5100`; the manifest's image ref starts with it.
    pull_prefix: String,
}

/// Asks the control plane for the project's build registry and logs Docker in
/// to it. `None` when it has none (an older control plane, or a runtime
/// without registries) or anything about it fails: images then go up as
/// tarballs, exactly as before.
fn project_registry(client: &mut CloudClient, pid: &str) -> Option<RegistryTarget> {
    if !cloud_has_feature(client, "registry_push") {
        return None;
    }
    let body: serde_json::Value = match client
        .post(&format!("/v1/projects/{}/registry", pid), &serde_json::json!({}))
    {
        Ok(resp) => resp.into_json().ok()?,
        Err(e) => {
            println!("  No build registry ({}); uploading image tarballs.", e);
            return None;
        }
    };
    let push_host = body["push_host"].as_str()?.to_string();
    let pull_prefix = body["pull_prefix"].as_str()?.to_string();
    let username = body["username"].as_str()?.to_string();
    let password = body["password"].as_str()?.to_string();

    // A tenant's first registry starts within seconds of that call, so the
    // login (which is also the readiness check) is retried for a while.
    let mut last_err = String::new();
    for _ in 0..30 {
        use std::io::Write;
        let child = std::process::Command::new("docker")
            .args(["login", &push_host, "--username", &username, "--password-stdin"])
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::piped())
            .spawn();
        let Ok(mut child) = child else {
            return None;
        };
        if let Some(mut stdin) = child.stdin.take() {
            let _ = stdin.write_all(password.as_bytes());
        }
        match child.wait_with_output() {
            Ok(out) if out.status.success() => {
                return Some(RegistryTarget {
                    push_host,
                    pull_prefix,
                });
            }
            Ok(out) => last_err = String::from_utf8_lossy(&out.stderr).trim().to_string(),
            Err(e) => last_err = e.to_string(),
        }
        std::thread::sleep(std::time::Duration::from_secs(2));
    }
    println!(
        "  Build registry {} not reachable ({}); uploading image tarballs.",
        push_host, last_err
    );
    None
}

/// Pushes the local `image_tag` to the build registry as `<slug>/<app>` and
/// returns the ref the control plane runs it by
/// (`<pull_prefix>/<slug>/<app>@sha256:...`) and its digest.
fn push_to_registry(
    target: &RegistryTarget,
    image_tag: &str,
    slug: &str,
    app: &str,
) -> Result<(String, String)> {
    let repo = format!("{}/{}", slug, app);
    // The builder's tag format, so the registry's retention (newest first, by
    // tag) orders CLI pushes and git-linked builds together.
    let tag = format!(
        "{}/{}:r-{}-cli",
        target.push_host,
        repo,
        chrono::Utc::now().format("%Y%m%dT%H%M%S")
    );
    let status = std::process::Command::new("docker")
        .args(["tag", image_tag, &tag])
        .status()
        .context("docker tag")?;
    if !status.success() {
        bail!("docker tag {} failed", tag);
    }
    println!("  Pushing '{}' to the build registry...", app);
    let out = std::process::Command::new("docker")
        .args(["push", &tag])
        .output()
        .context("docker push")?;
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    if !out.status.success() {
        bail!("docker push failed: {}", text.trim().lines().last().unwrap_or(""));
    }
    let digest = registry_digest(&text, &tag, &target.push_host, &repo)
        .context("docker push printed no digest")?;
    Ok((format!("{}/{}@{}", target.pull_prefix, repo, digest), digest))
}

/// The pushed manifest's digest: from `docker push` output
/// (`<tag>: digest: sha256:... size: ...`), else the image's RepoDigests.
fn registry_digest(push_output: &str, tag: &str, push_host: &str, repo: &str) -> Option<String> {
    let from_output = push_output.split_whitespace().skip_while(|w| *w != "digest:").nth(1);
    if let Some(d) = from_output.filter(|d| d.starts_with("sha256:") && d.len() == 71) {
        return Some(d.to_string());
    }
    let out = std::process::Command::new("docker")
        .args(["inspect", "--format", "{{range .RepoDigests}}{{println .}}{{end}}", tag])
        .output()
        .ok()?;
    let prefix = format!("{}/{}@", push_host, repo);
    String::from_utf8_lossy(&out.stdout)
        .lines()
        .find_map(|l| l.strip_prefix(&prefix).map(|d| d.to_string()))
}

/// A docker app's command: its `args`, else the image's own ENTRYPOINT + CMD,
/// else `deploy.cmd` (the same order as its tarball path).
fn docker_app_cmd(app_config: &backend::AppConfig, image_tag: &str) -> Option<String> {
    if app_config.args.is_empty() {
        get_docker_cmd(image_tag).or_else(|| app_config.deploy.as_ref().and_then(|d| d.cmd.clone()))
    } else {
        Some(app_config.args.join(" "))
    }
}

/// A docker app's deploy block, defaulted when it has none.
fn docker_app_deploy(app_config: &backend::AppConfig, port: u16) -> backend::AppDeployConfig {
    app_config.deploy.clone().unwrap_or(backend::AppDeployConfig {
        dockerfile: None,
        context: None,
        port: Some(port),
        ports: None,
        grpc_port: None,
        resources: None,
        expose: false,
        healthcheck: None,
        timeout: None,
        timeout_overridable: None,
        cmd: None,
        build_args: None,
        static_site: None,
    })
}

/// Points a manifest at a pushed registry image. `flat_semantics`: the
/// manifest's `cmd` is ENTRYPOINT + CMD (`get_docker_cmd`), written for a
/// flattened rootfs, so the runtime runs the real image the same way.
fn use_registry_image(manifest: &mut serde_json::Value, pull_ref: &str, digest: &str) {
    manifest["image"] = serde_json::json!(pull_ref);
    manifest["image_hash"] = serde_json::json!(digest);
    manifest["flat_semantics"] = serde_json::json!(true);
}

fn get_remote_image_hash(client: &CloudClient, pid: &str, image_name: &str) -> Option<String> {
    let url = format!(
        "{}/v1/projects/{}/images/{}/hash",
        client.base_url, pid, image_name
    );
    let resp = ureq::get(&url)
        .set("Authorization", &client.auth_header())
        .call()
        .ok()?;
    let data: serde_json::Value = resp.into_json().ok()?;
    let hash = data["hash"].as_str()?.to_string();
    if hash.is_empty() {
        None
    } else {
        Some(hash)
    }
}

/// A Read wrapper that prints upload progress percentage.
struct ProgressReader<'a> {
    data: &'a [u8],
    pos: usize,
    total: usize,
    label: String,
    last_pct: u8,
}

impl<'a> ProgressReader<'a> {
    fn new(data: &'a [u8], total: usize, label: &str) -> Self {
        Self {
            data,
            pos: 0,
            total,
            label: label.to_string(),
            last_pct: 0,
        }
    }
}

impl<'a> std::io::Read for ProgressReader<'a> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let remaining = &self.data[self.pos..];
        let n = std::cmp::min(buf.len(), remaining.len());
        buf[..n].copy_from_slice(&remaining[..n]);
        self.pos += n;
        let pct = if self.total > 0 {
            (self.pos * 100 / self.total) as u8
        } else {
            100
        };
        if pct != self.last_pct {
            self.last_pct = pct;
            print!("\r  {} {}%", self.label, pct);
            use std::io::Write;
            std::io::stdout().flush().ok();
        }
        Ok(n)
    }
}

// ---------------------------------------------------------------------------
// Deployment status display — animated inline table
// ---------------------------------------------------------------------------

const SPINNER_FRAMES: &[&str] = &["⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏"];

/// One row of the deploy table: a container of the deployment, or a dedicated
/// machine (`role == "machine"`, named, whose address is its public IP).
struct VmRow {
    /// The control plane's row id (a container's VM row, a machine's row):
    /// the identity that survives an address change. Empty from older
    /// control planes.
    id: String,
    role: String,
    name: String,
    ip: String,
    status: String,
    /// The finer word the control plane adds for a machine (creating, booting,
    /// healthy, serving, replaced); empty for a container.
    detail: String,
}

impl VmRow {
    /// SERVICE column: the role, or `machine/<name>` for a dedicated machine.
    fn service(&self) -> String {
        if self.role == "machine" && !self.name.is_empty() {
            format!("machine/{}", self.name)
        } else {
            self.role.clone()
        }
    }

    /// STATUS column: `starting (booting)` when the control plane said more.
    fn status_text(&self) -> String {
        if self.detail.is_empty() || self.detail == self.status {
            self.status.clone()
        } else {
            format!("{} ({})", self.status, self.detail)
        }
    }

    /// One row per control-plane id: a machine keeps its row while its
    /// address goes from empty (creating) to set (booting), and two
    /// generations of the same machine show as two rows during a roll.
    /// Without ids (an older control plane) a container is keyed by role and
    /// address.
    fn same(&self, other: &VmRow) -> bool {
        if self.role != other.role {
            return false;
        }
        if !self.id.is_empty() && !other.id.is_empty() {
            return self.id == other.id;
        }
        self.ip == other.ip
    }
}

/// Shared state between the SSE reader and the render thread.
struct DeployState {
    phase: String,
    vms: Vec<VmRow>,
    done: bool,
}

fn vm_icon(status: &str, spinner_frame: usize) -> String {
    match status {
        "running" => " ●".to_string(),
        "starting" => format!(" {}", SPINNER_FRAMES[spinner_frame % SPINNER_FRAMES.len()]),
        "failed" => " ✗".to_string(),
        "stopped" => " ○".to_string(),
        _ => " ·".to_string(), // pending
    }
}

fn vm_style(status: &str) -> &str {
    match status {
        "running" => "\x1b[32m",  // green
        "starting" => "\x1b[33m", // yellow
        "failed" => "\x1b[31m",   // red
        "stopped" => "\x1b[90m",  // dim
        _ => "\x1b[90m",          // dim / pending
    }
}

/// Render the full VM table in-place by moving the cursor up and overwriting.
fn render_vm_table(vms: &[VmRow], phase: &str, spinner_frame: usize, first_render: bool) {
    use std::io::Write;
    let mut out = std::io::stdout();

    // Layout: blank + phase + blank + header + vms + blank
    let total_lines = 4 + vms.len();

    if !first_render {
        write!(out, "\x1b[{}A", total_lines).ok();
    }

    // Phase header with padding
    let phase_label = match phase {
        "provisioning" => "Provisioning infrastructure",
        "deploying_apps" => "Deploying applications",
        "migrating" => "Running migrations",
        "running" => "Deployment complete",
        "failed" => "Deployment failed",
        _ => phase,
    };
    write!(out, "\r\x1b[2K\n").ok(); // top padding

    // Phase line with its own spinner for in-progress phases
    match phase {
        "running" => {
            write!(
                out,
                "\r\x1b[2K   \x1b[32m●\x1b[0m \x1b[1m{}\x1b[0m\n",
                phase_label
            )
            .ok();
        }
        "failed" => {
            write!(
                out,
                "\r\x1b[2K   \x1b[31m✗\x1b[0m \x1b[1m{}\x1b[0m\n",
                phase_label
            )
            .ok();
        }
        _ => {
            let f = SPINNER_FRAMES[spinner_frame % SPINNER_FRAMES.len()];
            write!(
                out,
                "\r\x1b[2K   \x1b[36m{}\x1b[0m \x1b[1m{}\x1b[0m\n",
                f, phase_label
            )
            .ok();
        }
    }

    write!(out, "\r\x1b[2K\n").ok(); // padding after phase

    // Header
    write!(
        out,
        "\r\x1b[2K   \x1b[90m  {:<14} {:<18} {}\x1b[0m\n",
        "SERVICE", "IP", "STATUS"
    )
    .ok();

    // VM rows
    for row in vms {
        let icon = vm_icon(&row.status, spinner_frame);
        let style = vm_style(&row.status);
        write!(
            out,
            "\r\x1b[2K   {}{}\x1b[0m {}{:<14}\x1b[0m \x1b[90m{:<18}\x1b[0m {}{}\x1b[0m\n",
            style,
            icon,
            style,
            row.service(),
            row.ip,
            style,
            row.status_text(),
        )
        .ok();
    }

    write!(out, "\r\x1b[2K").ok(); // bottom padding line (no newline, cursor stays)

    out.flush().ok();
}

/// Stream SSE deployment events and return the final status when the stream closes.
/// Uses an animated inline table with spinner for in-progress services.
/// Per-read timeout for the deployment SSE stream. A silently dead connection
/// (dropped by a NAT/LB without a FIN) otherwise blocks the reader FOREVER —
/// the classic "deploy stuck on migrations" hang: the deployment finishes
/// server-side while the CLI sits in a blocking read. On timeout we fall back
/// to polling the deployment status endpoint instead of failing the deploy.
fn events_read_timeout() -> Duration {
    let secs = std::env::var("SPKY_DEPLOY_EVENTS_READ_TIMEOUT_SECS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|v| *v > 0)
        .unwrap_or(120);
    Duration::from_secs(secs)
}

/// How long to wait for a freshly-provisioned SurrealDB VM's public URL to
/// become reachable before giving up and skipping migrations (default 5 min).
fn db_ready_timeout() -> Duration {
    let secs = std::env::var("SPKY_DB_READY_TIMEOUT_SECS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|v| *v > 0)
        .unwrap_or(300);
    Duration::from_secs(secs)
}

/// Overall deadline for the status-poll fallback (default 30 min).
fn deploy_poll_deadline() -> Duration {
    let secs = std::env::var("SPKY_DEPLOY_POLL_TIMEOUT_SECS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|v| *v > 0)
        .unwrap_or(1800);
    Duration::from_secs(secs)
}

/// Poll the deployment status endpoint until it reaches one of
/// `terminal_statuses`. Fallback path for when the SSE stream dies or goes
/// silent; bounded by `deploy_poll_deadline()`.
fn poll_deployment_status(
    client: &CloudClient,
    pid: &str,
    terminal_statuses: &[&str],
) -> Result<String> {
    let url = format!("{}/v1/projects/{}/deployment", client.base_url, pid);
    let deadline = std::time::Instant::now() + deploy_poll_deadline();
    loop {
        if let Ok(resp) = ureq::get(&url)
            .set("Authorization", &client.auth_header())
            .set("Accept", "application/json")
            .timeout(Duration::from_secs(30))
            .call()
        {
            if let Ok(data) = resp.into_json::<serde_json::Value>() {
                let dep = data.get("deployment").unwrap_or(&data);
                let status = dep["status"].as_str().unwrap_or("");
                if terminal_statuses.contains(&status) {
                    let error = dep["error"].as_str().unwrap_or("");
                    return Ok(if error.is_empty() {
                        status.to_string()
                    } else {
                        format!("{}|{}", status, error)
                    });
                }
            }
        }
        if std::time::Instant::now() >= deadline {
            bail!(
                "Timed out waiting for the deployment to reach one of {:?} \
                 (raise with SPKY_DEPLOY_POLL_TIMEOUT_SECS)",
                terminal_statuses
            );
        }
        thread::sleep(Duration::from_secs(5));
    }
}

fn stream_deployment_events(
    client: &CloudClient,
    pid: &str,
    terminal_statuses: &[&str],
) -> Result<String> {
    use std::sync::{Arc, Mutex};

    let events_url = format!("{}/v1/projects/{}/deployment/events", client.base_url, pid);
    // Bounded reads: without timeout_read a half-dead SSE connection blocks
    // `reader.lines()` indefinitely (no error, no EOF). See events_read_timeout.
    let agent = ureq::builder()
        .timeout_connect(Duration::from_secs(15))
        .timeout_read(events_read_timeout())
        .build();
    let sse_result = agent
        .get(&events_url)
        .set("Authorization", &client.auth_header())
        .set("Accept", "text/event-stream")
        .call();

    match sse_result {
        Ok(sse_resp) => {
            let reader = std::io::BufReader::new(sse_resp.into_reader());
            use std::io::BufRead;

            let is_tty = std::io::stdout().is_terminal();

            let state = Arc::new(Mutex::new(DeployState {
                phase: String::from("provisioning"),
                vms: Vec::new(),
                done: false,
            }));

            // Spawn a render thread that redraws every 80ms for spinner animation
            let render_state = Arc::clone(&state);
            let render_handle = if is_tty {
                Some(thread::spawn(move || {
                    let mut frame: usize = 0;
                    let mut rendered = false;

                    loop {
                        thread::sleep(Duration::from_millis(80));

                        let s = render_state.lock().unwrap();
                        if s.done {
                            // Final render
                            render_vm_table(&s.vms, &s.phase, frame, !rendered);
                            break;
                        }
                        if !s.vms.is_empty() {
                            render_vm_table(&s.vms, &s.phase, frame, !rendered);
                            rendered = true;
                        }
                        drop(s);

                        frame += 1;
                    }
                }))
            } else {
                None
            };

            let mut final_status = String::new();
            let mut deploy_error = String::new();
            let mut stream_died = false;

            for line in reader.lines() {
                let line = match line {
                    Ok(l) => l,
                    Err(_) => {
                        // Read error or per-read timeout — the stream died
                        // without the server closing it cleanly.
                        stream_died = true;
                        break;
                    }
                };
                let data = match line.strip_prefix("data: ") {
                    Some(d) => d,
                    None => continue,
                };
                let event: serde_json::Value = match serde_json::from_str(data) {
                    Ok(v) => v,
                    Err(_) => continue,
                };

                let event_type = event["type"].as_str().unwrap_or("");
                match event_type {
                    "vm" => {
                        let row = VmRow {
                            id: event["vm_id"].as_str().unwrap_or("").to_string(),
                            role: event["role"].as_str().unwrap_or("?").to_string(),
                            name: event["name"].as_str().unwrap_or("").to_string(),
                            ip: event["ip"].as_str().unwrap_or("?").to_string(),
                            status: event["status"].as_str().unwrap_or("?").to_string(),
                            detail: event["detail"].as_str().unwrap_or("").to_string(),
                        };

                        if is_tty {
                            let mut s = state.lock().unwrap();
                            if let Some(vm) = s.vms.iter_mut().find(|v| v.same(&row)) {
                                vm.ip = row.ip;
                                vm.status = row.status;
                                vm.detail = row.detail;
                            } else {
                                s.vms.push(row);
                            }
                        } else {
                            let icon = match row.status.as_str() {
                                "running" => "●",
                                "starting" => "◐",
                                "failed" => "✗",
                                "stopped" => "○",
                                _ => "·",
                            };
                            println!(
                                "  {} {:14} {:18} {}",
                                icon,
                                row.service(),
                                row.ip,
                                row.status_text()
                            );
                        }
                    }
                    "deployment" => {
                        let status = event["status"].as_str().unwrap_or("unknown");
                        final_status = status.to_string();
                        if let Some(err) = event["error"].as_str() {
                            if !err.is_empty() {
                                deploy_error = err.to_string();
                            }
                        }

                        if is_tty {
                            let mut s = state.lock().unwrap();
                            s.phase = status.to_string();
                        } else {
                            match status {
                                "provisioning" => println!("  ▸ Provisioning VMs..."),
                                "deploying_apps" => println!("  ▸ Deploying applications..."),
                                "migrating" | "running" | "failed" | "destroyed" => {}
                                _ => println!("  ▸ {}", status),
                            }
                        }

                        // Return as soon as the phase we're waiting on is
                        // reached. Waiting for the server to close the stream
                        // instead (the old behavior) hangs the CLI forever
                        // when the control plane keeps the connection open
                        // after the terminal event.
                        if terminal_statuses.contains(&status) {
                            break;
                        }
                    }
                    _ => {}
                }
            }

            // Signal render thread to stop and do final render
            if is_tty {
                {
                    let mut s = state.lock().unwrap();
                    s.done = true;
                }
                if let Some(handle) = render_handle {
                    handle.join().ok();
                }
                println!(); // final newline after table
            }

            // Stream ended without a terminal status (died mid-flight, or the
            // server closed early): the deployment is still progressing
            // server-side, so poll the status endpoint instead of hanging or
            // failing.
            if stream_died || !terminal_statuses.contains(&final_status.as_str()) {
                println!("  ▸ Event stream interrupted; polling deployment status...");
                return poll_deployment_status(client, pid, terminal_statuses);
            }

            if deploy_error.is_empty() {
                Ok(final_status)
            } else {
                Ok(format!("{}|{}", final_status, deploy_error))
            }
        }
        Err(ureq::Error::Status(code, resp)) => {
            let body = resp.into_string().unwrap_or_default();
            bail!("Failed to stream events (HTTP {}): {}", code, body);
        }
        Err(ureq::Error::Transport(_)) => {
            // Couldn't even open the stream — fall straight back to polling.
            println!("  ▸ Event stream unavailable; polling deployment status...");
            poll_deployment_status(client, pid, terminal_statuses)
        }
    }
}

pub fn status() -> Result<()> {
    let creds = require_credentials()?;
    let mut client = CloudClient::new(&creds);
    let (_, pid) = resolve_project_id(&mut client)?;

    let resp = client.get(&format!("/v1/projects/{}/deployment", pid))?;
    let data: serde_json::Value = resp.into_json().context("Failed to parse response")?;

    print_deployment_details(&data);
    Ok(())
}

/// SurrealDB connection details for a cloud-hosted project.
pub struct CloudSurreal {
    /// HTTP(S) endpoint of the deployment's SurrealDB.
    pub url: String,
    /// `root` on a dedicated deployment's DB. On the free plan's shared DB, the
    /// namespace-level user the control plane keeps for the project.
    pub username: String,
    /// Password issued for the deployment.
    pub password: String,
    /// Free plan: the project's namespace on the shared DB, which its user is
    /// defined on and confined to. `None` for a root login.
    pub auth_namespace: Option<String>,
    /// Free plan: the database the control plane put the project in. `None`
    /// leaves it to sp00ky.yml.
    pub database: Option<String>,
}

impl CloudSurreal {
    /// The namespace and database to work in, given sp00ky.yml's. A namespace
    /// login only reaches its own namespace, and the control plane chose the
    /// project's database there, so both win over the manifest.
    pub fn target(&self, namespace: &str, database: &str) -> (String, String) {
        match &self.auth_namespace {
            Some(ns) => (
                ns.clone(),
                self.database
                    .clone()
                    .unwrap_or_else(|| database.to_string()),
            ),
            None => (namespace.to_string(), database.to_string()),
        }
    }

    /// A client signed in with this login, working in `namespace`/`database`.
    pub fn client(&self, namespace: &str, database: &str) -> crate::surreal_client::SurrealClient {
        crate::surreal_client::SurrealClient::new(
            &self.url,
            namespace,
            database,
            &self.username,
            &self.password,
        )
        .with_auth_namespace(self.auth_namespace.as_deref())
    }
}

/// Resolve the SurrealDB HTTP endpoint and login for the project configured in
/// `sp00ky.yml` (or `SP00KY_CLOUD_PROJECT`) from Sp00ky Cloud, the same lookup
/// `spky project credentials` performs. This is what backs the `--cloud` flag
/// on the DB-connecting commands (`jobs`, `flag`, `migrate`): it requires a
/// configured project slug, valid credentials, and a deployed project, erroring
/// clearly otherwise rather than silently using local defaults. A dedicated
/// deployment yields its root login; a free project, which lives in a namespace
/// of the shared DB, yields that namespace's `owner` user.
pub fn resolve_cloud_surreal(config_path: &std::path::Path) -> Result<CloudSurreal> {
    let slug = std::env::var("SP00KY_CLOUD_PROJECT")
        .ok()
        .or_else(|| backend::load_config(config_path).slug)
        .ok_or_else(|| {
            anyhow::anyhow!(
                "No cloud project configured for --cloud. Add a `slug:` to \
                 sp00ky.yml or set SP00KY_CLOUD_PROJECT."
            )
        })?;

    let creds = load_credentials().ok_or_else(|| {
        anyhow::anyhow!("Not logged in to Sp00ky Cloud. Run `spky login` first to use --cloud.")
    })?;
    let mut client = CloudClient::new(&creds);

    let project = fetch_project(&mut client, &slug)?
        .ok_or_else(|| anyhow::anyhow!("Cloud project '{}' not found.", slug))?;
    let pid = project_id(&project);

    let resp = client.get(&format!("/v1/projects/{}/deployment", pid))?;
    let data: serde_json::Value = resp
        .into_json()
        .context("Failed to parse deployment response")?;

    let password = data["surrealdb_password"]
        .as_str()
        .or_else(|| data["db_password"].as_str())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            anyhow::anyhow!(
                "No SurrealDB password for project '{}'. Has it been deployed?",
                slug
            )
        })?
        .to_string();

    // A free project has no database of its own, so no root login: the control
    // plane keeps a namespace-level user for it on the shared DB, recorded at
    // deploy as `surrealdb_access`.
    let free = uses_shared_db_login(&project);
    let root_url = data["urls"]["surrealdb"].as_str().filter(|s| !s.is_empty());
    let access = &data["surrealdb_access"];
    if free || (root_url.is_none() && !access.is_null()) {
        return free_plan_surreal(&slug, access, password);
    }

    let url = root_url
        .ok_or_else(|| {
            anyhow::anyhow!(
                "No SurrealDB URL for project '{}'. Has it been deployed?",
                slug
            )
        })?
        .to_string();

    Ok(CloudSurreal {
        url,
        username: "root".to_string(),
        password,
        auth_namespace: None,
        database: None,
    })
}

/// The free plan's login from GET /deployment's `surrealdb_access`: its
/// namespace-level user on the shared DB, which signs in with the project's
/// password. Same cases as `spky project credentials`.
fn free_plan_surreal(
    slug: &str,
    access: &serde_json::Value,
    password: String,
) -> Result<CloudSurreal> {
    if access["external"].as_bool() == Some(true) {
        bail!(
            "Project '{}' uses its own SurrealDB ({}), and Sp00ky Cloud holds no login \
             for it. Declare it in sp00ky.yml (`surrealdb.hosting: external` with its \
             endpoint and credentials) or pass --url/--username/--password without --cloud.",
            slug,
            access["url"].as_str().unwrap_or("unknown URL")
        );
    }
    let (Some(url), Some(username), Some(namespace)) = (
        access["url"].as_str().filter(|s| !s.is_empty()),
        access["username"].as_str().filter(|s| !s.is_empty()),
        access["namespace"].as_str().filter(|s| !s.is_empty()),
    ) else {
        bail!(
            "Project '{}' has no database login yet. Free-plan projects get one on \
             their next `spky deploy`.",
            slug
        );
    };
    if let Some(level) = access["level"].as_str().filter(|l| *l != "namespace") {
        bail!(
            "Project '{}' has a '{}'-level database login, which this spky cannot sign in \
             with. Update spky.",
            slug,
            level
        );
    }
    Ok(CloudSurreal {
        url: url.to_string(),
        username: username.to_string(),
        password,
        auth_namespace: Some(namespace.to_string()),
        database: access["database"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(str::to_string),
    })
}

/// A fully-resolved external SurrealDB connection (endpoint + credentials).
pub struct ExternalSurreal {
    pub url: String,
    pub username: String,
    pub password: String,
}

/// Resolve an external ("bring-your-own") SurrealDB connection from the manifest,
/// decrypting any `{ vault: KEY }` credential references via the tenant vault.
///
/// For external hosting Sp00ky doesn't run the DB, so there's no deployment URL
/// to look up (that's only for managed/cloud DBs) — the endpoint and credentials
/// come straight from `sp00ky.yml`. The vault is only contacted when a credential
/// actually references it, so literal creds resolve offline.
pub fn resolve_external_surreal(config_path: &std::path::Path) -> Result<ExternalSurreal> {
    let config = backend::load_config(config_path);
    let resolved = config.resolved_surrealdb();

    let needs_vault = resolved.username.vault_key().is_some()
        || resolved.password.vault_key().is_some()
        || resolved
            .endpoint
            .as_ref()
            .and_then(|e| e.vault_key())
            .is_some();

    let vault = if needs_vault {
        let slug = std::env::var("SP00KY_CLOUD_PROJECT")
            .ok()
            .or(config.slug.clone())
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "SurrealDB credentials reference the vault, but no project is configured. \
                     Add a `slug:` to sp00ky.yml or set SP00KY_CLOUD_PROJECT."
                )
            })?;
        let creds = load_credentials().ok_or_else(|| {
            anyhow::anyhow!(
                "SurrealDB credentials reference the vault — run `spky login` first to resolve them."
            )
        })?;
        let mut client = CloudClient::new(&creds);
        let project = fetch_project(&mut client, &slug)?
            .ok_or_else(|| anyhow::anyhow!("Cloud project '{}' not found.", slug))?;
        let pid = project_id(&project);
        load_vault_map_for_deploy(&mut client, &pid, true)
    } else {
        std::collections::HashMap::new()
    };

    let url = match &resolved.endpoint {
        Some(e) => resolve_secret_value(e, &vault)?,
        None => bail!("SurrealDB hosting is 'external' but no endpoint URL was provided"),
    };
    let username = resolve_secret_value(&resolved.username, &vault)?;
    let password = resolve_secret_value(&resolved.password, &vault)?;
    Ok(ExternalSurreal {
        url,
        username,
        password,
    })
}

pub fn credentials(raw: bool) -> Result<()> {
    let creds = require_credentials()?;
    let mut client = CloudClient::new(&creds);
    let slug = resolve_project_slug()?;
    let project = fetch_project(&mut client, &slug)?
        .ok_or_else(|| anyhow::anyhow!("Project '{}' not found.", slug))?;
    let pid = project_id(&project);
    let free = uses_shared_db_login(&project);

    let resp = client.get(&format!("/v1/projects/{}/deployment", pid))?;
    let data: serde_json::Value = resp.into_json().context("Failed to parse response")?;

    // A free project has no database of its own. On the shared one it gets a
    // namespace-level user (recorded at deploy as `surrealdb_access`); the
    // project's root password alone signs in nowhere.
    let access = &data["surrealdb_access"];
    if free {
        if access["external"].as_bool() == Some(true) {
            bail!(
                "Project '{}' uses its own SurrealDB ({}). Sign in with the credentials \
                 from sp00ky.yml (`surrealdb.username` / `surrealdb.password`); Sp00ky \
                 Cloud does not manage them.",
                slug,
                access["url"].as_str().unwrap_or("unknown URL")
            );
        }
        if access["username"].as_str().is_none() {
            bail!(
                "Project '{}' has no database login yet. Free-plan projects get one on \
                 their next `spky deploy`.",
                slug
            );
        }
    }

    let password = data["surrealdb_password"]
        .as_str()
        .or_else(|| data["db_password"].as_str())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            anyhow::anyhow!(
                "No SurrealDB password available for this project. \
                 Has the project been deployed?"
            )
        })?;

    if raw {
        println!("{}", password);
        return Ok(());
    }

    if let Some(username) = access["username"].as_str() {
        println!("  SurrealDB URL:      {}", access["url"].as_str().unwrap_or("(unknown)"));
        println!("  Namespace:          {}", access["namespace"].as_str().unwrap_or(&slug));
        println!("  Database:           {}", access["database"].as_str().unwrap_or("main"));
        println!("  Username:           {}", username);
        println!("  Password:           {}", password);
        println!();
        println!(
            "  Sign in at the namespace level, not as root (Surrealist: Authentication > Namespace)."
        );
        return Ok(());
    }

    let url = data["urls"]["surrealdb"].as_str().unwrap_or("(unknown)");
    println!("  SurrealDB URL:      {}", url);
    println!("  Username:           root");
    println!("  Password:           {}", password);
    Ok(())
}

// ---------------------------------------------------------------------------
// Log streaming
// ---------------------------------------------------------------------------

/// Known service names and their display colors.
pub fn service_color(service: &str) -> crossterm::style::Color {
    use crossterm::style::Color;
    match service {
        "surrealdb" => Color::Cyan,
        "scheduler" => Color::Yellow,
        "ssp" => Color::Green,
        "backend" => Color::Magenta,
        "machine" => Color::Magenta,
        "frontend" => Color::Blue,
        _ => Color::White,
    }
}

/// Expand blueprint names and comma-separated service lists into a set of service names.
fn resolve_filters(filter: Option<&str>, service: Option<&str>) -> Option<Vec<String>> {
    // --filter takes precedence over deprecated --service
    let raw = filter.or(service)?;
    let mut services = Vec::new();
    for token in raw.split(',') {
        let token = token.trim().to_lowercase();
        match token.as_str() {
            "spooky" => {
                services.push("ssp".to_string());
                services.push("scheduler".to_string());
            }
            other if !other.is_empty() => {
                services.push(other.to_string());
            }
            _ => {}
        }
    }
    if services.is_empty() {
        None
    } else {
        Some(services)
    }
}

/// Check if a service name matches any of the filter patterns.
/// Supports exact match and simple glob patterns with `*` and `?`.
fn matches_filter(service: &str, filters: &[String]) -> bool {
    fn glob_match(pattern: &str, text: &str) -> bool {
        let mut star_p = None;
        let mut star_t = None;
        let pattern: Vec<char> = pattern.chars().collect();
        let text: Vec<char> = text.chars().collect();
        let (mut pi, mut ti) = (0, 0);
        while ti < text.len() {
            if pi < pattern.len() && (pattern[pi] == '?' || pattern[pi] == text[ti]) {
                pi += 1;
                ti += 1;
            } else if pi < pattern.len() && pattern[pi] == '*' {
                star_p = Some(pi);
                star_t = Some(ti);
                pi += 1;
            } else if let Some(sp) = star_p {
                pi = sp + 1;
                let st = star_t.unwrap() + 1;
                star_t = Some(st);
                ti = st;
            } else {
                return false;
            }
        }
        while pi < pattern.len() && pattern[pi] == '*' {
            pi += 1;
        }
        pi == pattern.len()
    }

    filters.iter().any(|f| {
        if f.contains('*') || f.contains('?') {
            glob_match(f, service)
        } else {
            f == service
        }
    })
}

/// Strip ANSI escape sequences from a string so ratatui's cell-width
/// tracking stays in sync with what the terminal actually renders.
fn strip_ansi(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars();
    while let Some(c) = chars.next() {
        if c == '\x1b' {
            // Skip ESC [ ... (final byte in 0x40–0x7E)
            if let Some(next) = chars.next() {
                if next == '[' {
                    for c2 in chars.by_ref() {
                        if c2.is_ascii() && (0x40..=0x7E).contains(&(c2 as u8)) {
                            break;
                        }
                    }
                }
                // else: lone ESC + char, just skip both
            }
        } else {
            out.push(c);
        }
    }
    out
}

/// A single log line as streamed by the backend's SSE endpoint.
///
/// The wire format is JSON: `{"service": "...", "timestamp": "...", "message": "..."}`.
/// Older deployments emitted plain `[service] message` lines; `parse_log_line`
/// keeps a fallback path so those keep working while we roll out the richer format.
///
/// `timestamp` uses a flexible deserializer that accepts:
///   - RFC-3339 strings (`"2026-04-22T10:23:45.123Z"`)
///   - Unix seconds (i64)
///   - Unix milliseconds (i64, detected when the value exceeds 10¹⁰)
///   - Float seconds (f64)
/// so we don't silently drop the timestamp when a deployment uses a
/// non-standard encoding.
#[derive(Debug, Clone, serde::Deserialize)]
pub struct LogEntry {
    pub service: String,
    #[serde(default, deserialize_with = "deserialize_flexible_timestamp")]
    pub timestamp: Option<chrono::DateTime<chrono::Utc>>,
    pub message: String,
    // Captured off the wire for the upcoming TUI (colored severity column).
    // Not yet read by the stdout printer, so silence the dead-code lint.
    #[allow(dead_code)]
    #[serde(default)]
    pub level: Option<String>,
}

impl LogEntry {
    pub fn ts(&self) -> Option<chrono::DateTime<chrono::Utc>> {
        self.timestamp
    }
}

fn deserialize_flexible_timestamp<'de, D>(
    d: D,
) -> std::result::Result<Option<chrono::DateTime<chrono::Utc>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    use serde::Deserialize;
    let v = Option::<serde_json::Value>::deserialize(d)?;
    Ok(match v {
        Some(serde_json::Value::String(s)) => chrono::DateTime::parse_from_rfc3339(&s)
            .ok()
            .map(|t| t.with_timezone(&chrono::Utc)),
        Some(serde_json::Value::Number(n)) => {
            if let Some(i) = n.as_i64() {
                if i.abs() > 10_000_000_000 {
                    chrono::DateTime::from_timestamp_millis(i)
                } else {
                    chrono::DateTime::from_timestamp(i, 0)
                }
            } else if let Some(f) = n.as_f64() {
                let secs = f.trunc() as i64;
                let nanos = (f.fract() * 1_000_000_000.0) as u32;
                chrono::DateTime::from_timestamp(secs, nanos)
            } else {
                None
            }
        }
        _ => None,
    })
}

/// Parse a SSE `data:` payload. Prefers JSON (the current backend format);
/// falls back to the legacy `[service] message` plain-text form.
pub fn parse_log_line(data: &str) -> Option<LogEntry> {
    let data = data.trim();
    if data.is_empty() {
        return None;
    }
    // Drop SSE control sentinels (`done`, `[done]`, `close`, …) up front so
    // they don't slip through as fake log entries — these are stream markers
    // some server implementations emit and they'd otherwise render as noisy
    // lines in the TUI / stdout.
    if is_stream_sentinel(data) {
        return None;
    }
    if data.starts_with('{') {
        if let Ok(mut entry) = serde_json::from_str::<LogEntry>(data) {
            entry.message = strip_ansi(&entry.message);
            return Some(entry);
        }
    }
    if data.starts_with('[') {
        if let Some(end) = data.find(']') {
            let service = data[1..end].to_string();
            let message = strip_ansi(data[end + 1..].trim_start());
            return Some(LogEntry {
                service,
                timestamp: None,
                message,
                level: None,
            });
        }
    }
    Some(LogEntry {
        service: "unknown".to_string(),
        timestamp: None,
        message: strip_ansi(data),
        level: None,
    })
}

/// SSE control words that the server sometimes emits alongside real log
/// entries. We drop them so they don't render as fake log lines.
fn is_stream_sentinel(s: &str) -> bool {
    matches!(
        s.to_ascii_lowercase().as_str(),
        "done" | "close" | "closed" | "eof" | "end" | "[done]" | "[end]" | "--end--"
    )
}

enum LogEvent {
    Entry(LogEntry),
    Eof,
    Error(String),
}

/// Spawn a background thread that reads the SSE stream and sends parsed log events.
fn spawn_sse_reader(
    url: String,
    auth_header: String,
    tx: std::sync::mpsc::Sender<LogEvent>,
) -> thread::JoinHandle<()> {
    thread::spawn(move || {
        let resp = ureq::get(&url)
            .set("Authorization", &auth_header)
            .set("Accept", "text/event-stream")
            .call();

        match resp {
            Ok(resp) => {
                // Use a small buffer so lines are yielded promptly over the SSE
                // stream, rather than waiting for the default 8KB to fill.
                let reader = std::io::BufReader::with_capacity(512, resp.into_reader());
                use std::io::BufRead;
                for line in reader.lines() {
                    match line {
                        Ok(line) => {
                            if let Some(data) = line
                                .strip_prefix("data: ")
                                .or_else(|| line.strip_prefix("data:"))
                            {
                                if let Some(entry) = parse_log_line(data) {
                                    if tx.send(LogEvent::Entry(entry)).is_err() {
                                        return;
                                    }
                                }
                            }
                        }
                        Err(e) => {
                            let _ = tx.send(LogEvent::Error(format!("Read error: {}", e)));
                            return;
                        }
                    }
                }
                let _ = tx.send(LogEvent::Eof);
            }
            Err(ureq::Error::Status(code, resp)) => {
                let body = resp.into_string().unwrap_or_default();
                let _ = tx.send(LogEvent::Error(format!("HTTP {}: {}", code, body)));
            }
            Err(ureq::Error::Transport(t)) => {
                let _ = tx.send(LogEvent::Error(format!("Connection error: {}", t)));
            }
        }
    })
}

/// Non-split mode: colored streaming output to stdout.
fn logs_stream(
    rx: std::sync::mpsc::Receiver<LogEvent>,
    filters: &Option<Vec<String>>,
    show_timestamps: bool,
) -> Result<()> {
    use crossterm::style::{Color, ResetColor, SetForegroundColor};
    use std::io::Write;

    let stdout = std::io::stdout();
    let mut out = stdout.lock();

    loop {
        match rx.recv() {
            Ok(LogEvent::Entry(entry)) => {
                if let Some(ref f) = filters {
                    if !matches_filter(&entry.service, f) {
                        continue;
                    }
                }
                if show_timestamps {
                    if let Some(ts) = entry.ts() {
                        let _ = crossterm::execute!(out, SetForegroundColor(Color::DarkGrey));
                        let _ = write!(out, "{} ", ts.format("%Y-%m-%dT%H:%M:%S%.3fZ"));
                        let _ = crossterm::execute!(out, ResetColor);
                    }
                }
                let color = service_color(&entry.service);
                let _ = crossterm::execute!(out, SetForegroundColor(color));
                let _ = write!(out, "[{}]", entry.service);
                let _ = crossterm::execute!(out, SetForegroundColor(Color::Reset));
                let _ = crossterm::execute!(out, ResetColor);
                let _ = writeln!(out, " {}", entry.message);
                let _ = out.flush();
            }
            Ok(LogEvent::Eof) => break,
            Ok(LogEvent::Error(e)) => bail!("{}", e),
            Err(_) => break,
        }
    }
    Ok(())
}

/// Split mode: ratatui TUI with one panel per service.
fn logs_split(
    rx: std::sync::mpsc::Receiver<LogEvent>,
    filters: &Option<Vec<String>>,
    direction: ratatui::layout::Direction,
) -> Result<()> {
    use crossterm::event::{self, Event, KeyCode, KeyModifiers};
    use crossterm::terminal::{EnterAlternateScreen, LeaveAlternateScreen};
    use ratatui::layout::{Constraint, Layout};
    use ratatui::style::{Color, Style};
    use ratatui::text::{Line, Span};
    use ratatui::widgets::{Block, Borders, Paragraph};
    use std::collections::{HashMap, VecDeque};

    const MAX_LINES: usize = 1000;
    const MIN_PANEL_HEIGHT: u16 = 4; // border top + 2 content lines + border bottom

    // If an explicit filter is set, pre-create panels for those services.
    // Otherwise we dynamically add panels as data arrives.
    let explicit_filter = filters.is_some();
    let has_glob = filters
        .as_ref()
        .is_some_and(|f| f.iter().any(|p| p.contains('*') || p.contains('?')));
    let mut panel_order: Vec<String> = if !has_glob {
        if let Some(ref f) = filters {
            let mut v: Vec<String> = f.iter().cloned().collect();
            v.sort();
            v
        } else {
            Vec::new()
        }
    } else {
        Vec::new()
    };

    let mut panels: HashMap<String, VecDeque<String>> = HashMap::new();
    for svc in &panel_order {
        panels.insert(svc.clone(), VecDeque::new());
    }

    // Install panic hook to restore terminal
    let original_hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        let _ = crossterm::terminal::disable_raw_mode();
        let _ = crossterm::execute!(std::io::stderr(), LeaveAlternateScreen);
        original_hook(info);
    }));

    // Flush any pending stdout before taking over the terminal
    use std::io::Write;
    std::io::stdout().flush()?;

    crossterm::terminal::enable_raw_mode()?;
    let mut stdout = std::io::stdout();
    crossterm::execute!(
        stdout,
        EnterAlternateScreen,
        crossterm::terminal::Clear(crossterm::terminal::ClearType::All),
        crossterm::cursor::Hide,
        crossterm::cursor::MoveTo(0, 0)
    )?;
    let backend = ratatui::backend::CrosstermBackend::new(stdout);
    let mut terminal = ratatui::Terminal::new(backend)?;
    terminal.clear()?;

    let mut stream_ended = false;

    loop {
        // Drain all pending log events (non-blocking)
        if !stream_ended {
            loop {
                match rx.try_recv() {
                    Ok(LogEvent::Entry(entry)) => {
                        let LogEntry {
                            service, message, ..
                        } = entry;
                        // Dynamically add panels for new services (when no explicit filter)
                        if !panels.contains_key(&service) {
                            if explicit_filter {
                                if let Some(ref f) = filters {
                                    if !matches_filter(&service, f) {
                                        continue; // skip services not matching the filter
                                    }
                                }
                                // Glob-matched service: dynamically add panel
                            }
                            panel_order.push(service.clone());
                            panels.insert(service.clone(), VecDeque::new());
                        }
                        if let Some(buf) = panels.get_mut(&service) {
                            buf.push_back(message);
                            if buf.len() > MAX_LINES {
                                buf.pop_front();
                            }
                        }
                    }
                    Ok(LogEvent::Eof) => {
                        for buf in panels.values_mut() {
                            buf.push_back("--- Stream ended ---".to_string());
                        }
                        stream_ended = true;
                        break;
                    }
                    Ok(LogEvent::Error(e)) => {
                        for buf in panels.values_mut() {
                            buf.push_back(format!("--- Error: {} ---", e));
                        }
                        stream_ended = true;
                        break;
                    }
                    Err(std::sync::mpsc::TryRecvError::Empty) => break,
                    Err(std::sync::mpsc::TryRecvError::Disconnected) => {
                        stream_ended = true;
                        break;
                    }
                }
            }
        }

        // Render
        let stream_status = stream_ended;
        let visible_panels: Vec<String> = panel_order.clone();
        terminal.draw(|frame| {
            if visible_panels.is_empty() {
                let msg = Paragraph::new(Line::from(Span::styled(
                    " Waiting for logs...",
                    Style::default().fg(Color::DarkGray),
                )));
                frame.render_widget(msg, frame.area());
                return;
            }

            // Reserve 1 line at the bottom for the status bar
            let outer = Layout::default()
                .direction(ratatui::layout::Direction::Vertical)
                .constraints([Constraint::Min(0), Constraint::Length(1)])
                .split(frame.area());

            let panel_area = outer[0];
            let status_area = outer[1];

            // Cap visible panels to what fits (each panel needs at least MIN_PANEL_HEIGHT)
            let max_panels = (panel_area.height / MIN_PANEL_HEIGHT) as usize;
            let show: &[String] = if visible_panels.len() > max_panels && max_panels > 0 {
                &visible_panels[..max_panels]
            } else {
                &visible_panels
            };
            let n = show.len() as u32;

            let constraints: Vec<Constraint> = (0..n).map(|_| Constraint::Ratio(1, n)).collect();
            let chunks = Layout::default()
                .direction(direction.clone())
                .constraints(constraints)
                .split(panel_area);

            for (i, svc) in show.iter().enumerate() {
                let color: Color = match service_color(svc) {
                    crossterm::style::Color::Cyan => Color::Cyan,
                    crossterm::style::Color::Yellow => Color::Yellow,
                    crossterm::style::Color::Green => Color::Green,
                    crossterm::style::Color::Magenta => Color::Magenta,
                    crossterm::style::Color::Blue => Color::Blue,
                    _ => Color::White,
                };

                let area = chunks[i];
                if area.height < 3 {
                    continue; // skip panels too small to render
                }
                let inner_height = area.height.saturating_sub(2) as usize;
                let buf = &panels[svc];
                let start = buf.len().saturating_sub(inner_height);
                let lines: Vec<Line> = buf
                    .iter()
                    .skip(start)
                    .map(|l| Line::from(Span::raw(l.as_str())))
                    .collect();

                let block = Block::default()
                    .borders(Borders::ALL)
                    .border_style(Style::default().fg(color))
                    .title(format!(" {} ", svc))
                    .title_style(Style::default().fg(color));

                let paragraph = Paragraph::new(lines).block(block);

                frame.render_widget(paragraph, area);
            }

            // Status bar
            let status_text = if stream_status {
                " Stream disconnected — press q to exit"
            } else {
                " Streaming logs — press q to exit"
            };
            let status_color = if stream_status {
                Color::Red
            } else {
                Color::DarkGray
            };
            let status = Paragraph::new(Line::from(Span::styled(
                status_text,
                Style::default().fg(status_color),
            )));
            frame.render_widget(status, status_area);
        })?;

        // Handle input (250ms poll for ~4fps refresh)
        if event::poll(Duration::from_millis(250))? {
            if let Event::Key(key) = event::read()? {
                match key.code {
                    KeyCode::Char('q') => break,
                    KeyCode::Char('c') if key.modifiers.contains(KeyModifiers::CONTROL) => break,
                    _ => {}
                }
            }
        }
    }

    crossterm::terminal::disable_raw_mode()?;
    crossterm::execute!(
        terminal.backend_mut(),
        LeaveAlternateScreen,
        crossterm::cursor::Show
    )?;
    Ok(())
}

/// Bundle for `logs()` so adding new flags doesn't keep widening the
/// function signature.
pub(crate) struct LogsArgs {
    pub filter: Option<String>,
    pub split: Option<String>,
    pub since: Option<String>,
    pub until: Option<String>,
    pub grep: Option<String>,
    pub interactive: bool,
    pub follow: bool,
    pub service: Option<String>,
}

/// Parse `--since` / `--until`: either the literal `now`, a humantime
/// duration ("2h", "1d12h") relative to now, or an RFC-3339 timestamp.
/// Returns UTC.
fn parse_time_anchor(input: &str) -> Result<chrono::DateTime<chrono::Utc>> {
    let trimmed = input.trim();
    if trimmed.eq_ignore_ascii_case("now") {
        return Ok(chrono::Utc::now());
    }
    if let Ok(ts) = chrono::DateTime::parse_from_rfc3339(trimmed) {
        return Ok(ts.with_timezone(&chrono::Utc));
    }
    let dur = humantime::parse_duration(trimmed)
        .with_context(|| format!("Invalid duration or RFC-3339 timestamp: {:?}", input))?;
    let chrono_dur = chrono::Duration::from_std(dur)
        .with_context(|| format!("Duration too large: {:?}", input))?;
    Ok(chrono::Utc::now() - chrono_dur)
}

/// `spky stats` — live resource graphs for the current project's deployment.
pub fn stats(window: Option<String>, filter: Option<Vec<String>>) -> Result<()> {
    let creds = require_credentials()?;
    let mut client = CloudClient::new(&creds);
    let (slug, pid) = resolve_project_id(&mut client)?;

    crate::stats_tui::run(crate::stats_tui::StatsArgs {
        base_url: client.base_url.clone(),
        auth_header: client.auth_header(),
        pid,
        slug,
        window: window.unwrap_or_else(|| "15m".to_string()),
        filter,
    })
}

pub fn logs(args: LogsArgs) -> Result<()> {
    let LogsArgs {
        filter,
        split,
        since,
        until,
        grep,
        interactive,
        follow,
        service,
    } = args;

    if interactive && split.is_some() {
        bail!("`--interactive` and `--split` can't be combined; pick one TUI.");
    }

    let creds = require_credentials()?;
    let mut client = CloudClient::new(&creds);
    let (slug, pid) = resolve_project_id(&mut client)?;

    let filters = resolve_filters(filter.as_deref(), service.as_deref());

    // Resolve time window up-front so user sees errors before connecting.
    let since_ts = since.as_deref().map(parse_time_anchor).transpose()?;
    let until_ts = until.as_deref().map(parse_time_anchor).transpose()?;

    let has_history_window = since_ts.is_some() || until_ts.is_some() || grep.is_some();

    if interactive {
        // Hand everything over to the TUI. It owns its own fetchers
        // (initial window, scroll-back pagination, follow stream) so we
        // don't build a URL here.
        return crate::logs_browser::launch(
            client.base_url.clone(),
            client.auth_header(),
            pid,
            filters,
            since_ts,
            until_ts,
            grep,
            follow,
        );
    }

    // Build the query string. We only ask the server to close the stream
    // (`tail=false`) when the user has set a BOUNDED window via `--until`;
    // everything else — including a bare `--since 1h` — replays history and
    // then keeps tailing live (the server's default behaviour). This matches
    // `kubectl logs --since` / `journalctl --since -f` expectations: `--since`
    // is "also give me this much past", not "exit after this window".
    let mut query: Vec<(String, String)> = Vec::new();
    if let Some(ts) = since_ts {
        query.push(("since".to_string(), ts.to_rfc3339()));
    }
    if let Some(ts) = until_ts {
        query.push(("until".to_string(), ts.to_rfc3339()));
    }
    if let Some(ref g) = grep {
        query.push(("q".to_string(), g.clone()));
    }
    let bounded = until_ts.is_some();
    if bounded {
        query.push(("tail".to_string(), "false".to_string()));
    }

    let path = format!("/v1/projects/{}/logs", pid);
    let url = if query.is_empty() {
        format!("{}{}", client.base_url, path)
    } else {
        let qs: Vec<String> = query
            .iter()
            .map(|(k, v)| format!("{}={}", urlencode(k), urlencode(v)))
            .collect();
        format!("{}{}?{}", client.base_url, path, qs.join("&"))
    };
    let auth_header = client.auth_header();

    let is_split = split.is_some();

    if !is_split {
        let mode = if bounded {
            "Fetching bounded log window"
        } else if has_history_window {
            "Replaying history + streaming live"
        } else {
            "Streaming live logs"
        };
        println!("{} for '{}' (Ctrl+C to stop)...", mode, slug);
        if let Some(ref f) = filters {
            let mut names: Vec<&str> = f.iter().map(|s| s.as_str()).collect();
            names.sort();
            println!("Filtering services: {}", names.join(", "));
        }
        if let Some(ts) = since_ts {
            println!("Since: {}", ts.to_rfc3339());
        }
        if let Some(ts) = until_ts {
            println!("Until: {}", ts.to_rfc3339());
        }
        if let Some(ref g) = grep {
            println!("Grep: /{}/", g);
        }
        println!();
    }

    let (tx, rx) = std::sync::mpsc::channel();
    let _reader = spawn_sse_reader(url, auth_header, tx);

    // Show timestamps whenever we're replaying history (user cares about "when");
    // live-only tail keeps the existing compact `[service] message` format.
    let show_timestamps = has_history_window;

    match split.as_deref() {
        Some("h") => logs_split(rx, &filters, ratatui::layout::Direction::Vertical)?,
        Some("v") => logs_split(rx, &filters, ratatui::layout::Direction::Horizontal)?,
        Some(other) => bail!(
            "Invalid split mode '{}'. Use 'h' (horizontal) or 'v' (vertical).",
            other
        ),
        None => logs_stream(rx, &filters, show_timestamps)?,
    }

    Ok(())
}

/// Percent-encode a query-string value. We only need a minimal, dependency-free
/// implementation — regex-y strings in `--grep` can contain `+`, `&`, spaces,
/// etc., which would otherwise corrupt the URL.
pub fn urlencode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.as_bytes() {
        match *b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(*b as char);
            }
            _ => out.push_str(&format!("%{:02X}", b)),
        }
    }
    out
}

pub fn scale(ssp: u32) -> Result<()> {
    let creds = require_credentials()?;
    let mut client = CloudClient::new(&creds);
    let (_, pid) = resolve_project_id(&mut client)?;

    let resp = client.post(
        &format!("/v1/projects/{}/scale", pid),
        &serde_json::json!({ "ssp_count": ssp }),
    )?;

    let result: serde_json::Value = resp.into_json().context("Failed to parse response")?;
    let count = result["ssp_count"].as_u64().unwrap_or(ssp as u64);

    println!("Scaling to {} SSP instance(s)...", count);
    poll_scale_completion(&mut client, &pid, ssp)?;
    Ok(())
}

/// Push the local schema to a free (Cloudflare) project's SSP node. Builds the
/// full server schema (user tables + change-push events + meta tables) WITHOUT
/// the remote-function/`$sp00ky_*` param DEFINEs — the control plane owns those
/// for free projects — and POSTs it to the schema proxy, which applies it to the
/// project's database with server-side creds and reloads the node.
pub fn push() -> Result<()> {
    let creds = require_credentials()?;
    let mut client = CloudClient::new(&creds);
    let (slug, pid) = resolve_project_id(&mut client)?;
    push_schema_inner(&mut client, &slug, &pid)
}

/// Build the local server schema and POST it to the schema proxy. Shared by the
/// standalone `spky push` and the free-project tail of `spky deploy`.
pub(crate) fn push_schema_inner(client: &mut CloudClient, slug: &str, pid: &str) -> Result<()> {
    let config_path = std::env::current_dir()?.join("sp00ky.yml");
    let config = backend::load_config(&config_path);
    config.validate()?;

    let config_dir = config_path.parent().unwrap_or(std::path::Path::new("."));
    let schema_rel = config.resolved_schema().schema;
    let input_path = config_dir.join(&schema_rel);
    if !input_path.exists() {
        bail!("schema file not found: {}", input_path.display());
    }

    // The `@crdt` text mirrors re-asserted with OVERWRITE, as
    // `apply_internal_schema` does on the VM path: the schema below defines
    // user fields without it, so a field that existed before it was annotated
    // would keep its old type and stay writable by clients.
    let crdt_mirrors = crate::crdt_schema::expand(
        &std::fs::read_to_string(&input_path).context("failed to read schema")?,
        crate::crdt_schema::Target::Server,
    )?
    .mirror_defs;

    let builder_config = crate::schema_builder::SchemaBuilderConfig {
        input_path,
        config_path: Some(config_path.clone()),
        mode: config.mode.clone().unwrap_or_default(),
        endpoint: None,
        secret: None,
        include_functions: false,
    };
    let mut sql = crate::schema_builder::build_server_schema(&builder_config)
        .context("failed to build schema")?;
    if !crdt_mirrors.is_empty() {
        sql.push('\n');
        sql.push_str(&crdt_mirrors);
    }

    // Append the per-table ingest/versioning events. `build_server_schema`
    // omits them (the VM path applies them separately via
    // `apply_internal_schema`), but the free/Cloudflare node has no such step —
    // without these events SurrealDB never POSTs mutations to the SSP's
    // `/ingest`, so no incremental updates reach the node and realtime is dead.
    let events = crate::schema_builder::build_server_events(&builder_config)
        .context("failed to build sp00ky ingest events")?;
    sql.push('\n');
    sql.push_str(&events);

    // The client's functions: the view lifecycle ones (without
    // `fn::query::leave` every page's pagehide release failed and its views
    // stayed registered for their full TTL; on threads-e2e, canary.349, the SSP
    // held 500-600 views for a few open pages) and the ones that call the SSP,
    // with `{{ENDPOINT}}`/`{{SECRET}}` for the control plane to fill in. An
    // older control plane re-seeds register, heartbeat and info after the
    // apply, so this is never worse there.
    sql.push('\n');
    sql.push_str(&crate::schema_builder::cloudflare_remote_functions());

    // The `push:` block, stored the way `apply_internal_schema` stores it on
    // the VM path (`_00_push_config:default`). Not part of
    // `build_server_schema`, which also feeds `schema diff`: a data write has
    // no place in a generated migration. `config.validate()` above already
    // refused an invalid block.
    let push_spec = crate::push_sync::spec_of(&config.push())?;
    sql.push('\n');
    sql.push_str(&crate::push_sync::upsert_sql(&push_spec));

    // Schedules, workflows, retention and job policies, as
    // `apply_internal_schema` syncs them on the VM path. The proxy only
    // applies SQL, so this is the read-free form of `schedule_sync::sync`.
    let mut processor = backend::BackendProcessor::new();
    processor.process(&config_path)?;
    let (schedule_sql, schedule_error) =
        crate::schedule_sync::sync_sql(&config, &processor, config_dir)?;
    if let Some(e) = schedule_error {
        crate::ui::warn(format!(
            "schedules not synced: {e:#} (`spky lint` shows it; the policies still are)"
        ));
    }
    sql.push('\n');
    sql.push_str(&schedule_sql);

    let sql = crate::schema_builder::idempotent_push_sql(&sql);

    println!("Pushing schema for '{}' ({} bytes)...", slug, sql.len());
    client
        .post(
            &format!("/v1/projects/{}/schema", pid),
            &serde_json::json!({ "sql": sql }),
        )
        .context("schema push failed (is this a free/cloudflare project?)")?;
    println!("  ▸ Schema queued — the SSP node will reload to pick it up.");
    Ok(())
}

/// Role targets a user may name, and the role they map to. `db` is the alias
/// worth having: nobody thinks of the database as "surrealdb" when it is down.
const RESTART_ROLE_ALIASES: &[(&str, &str)] = &[
    ("db", "surrealdb"),
    ("database", "surrealdb"),
    ("surrealdb", "surrealdb"),
    ("surreal", "surrealdb"),
    ("scheduler", "scheduler"),
    ("ssp", "ssp"),
    ("ssps", "ssp"),
    ("backend", "backend"),
    ("backends", "backend"),
    ("frontend", "frontend"),
    ("frontends", "frontend"),
];

/// App names running in the deployment, mapped to the role that hosts them.
///
/// Read from `vms[].metadata.app_name` — the very column the control plane
/// filters on — so a name that resolves here is a name the server can match.
/// Anything else is rejected locally rather than queued as a restart that
/// would stop nothing and still report success.
fn deployed_apps(data: &serde_json::Value) -> std::collections::BTreeMap<String, String> {
    let mut apps = std::collections::BTreeMap::new();
    if let Some(vms) = data.get("vms").and_then(|v| v.as_array()) {
        for vm in vms {
            // Only live rows: a stopped VM from a superseded deployment is not
            // something a restart can act on.
            if !matches!(
                vm.get("status").and_then(|v| v.as_str()),
                Some("running") | Some("starting") | Some("pending")
            ) {
                continue;
            }
            let name = vm
                .get("metadata")
                .and_then(|m| m.get("app_name"))
                .and_then(|v| v.as_str())
                .unwrap_or("");
            let role = vm.get("role").and_then(|v| v.as_str()).unwrap_or("");
            if !name.is_empty() && !role.is_empty() {
                apps.insert(name.to_string(), role.to_string());
            }
        }
    }
    apps
}

/// Whether the control plane advertises `feature` in `/health`'s `features`
/// list. Probed there rather than inferred from a response, because by the
/// time a response comes back the action is already queued, and an older
/// control plane would have queued the wrong one (or silently done something
/// else with a key it does not know).
///
/// Unreachable or unparseable `/health` reads as "yes": it is not evidence of
/// an old control plane, and failing closed would block exactly the kind of
/// incident some of these actions exist for. The real request surfaces a real
/// outage. A `/health` WITHOUT a `features` key is a build older than
/// capability reporting, and reads as "no".
fn cloud_has_feature(client: &mut CloudClient, feature: &str) -> bool {
    let Ok(resp) = client.get("/health") else {
        return true;
    };
    let Ok(body) = resp.into_json::<serde_json::Value>() else {
        return true;
    };
    match body.get("features").and_then(|f| f.as_array()) {
        Some(features) => features.iter().any(|f| f.as_str() == Some(feature)),
        None => false,
    }
}

/// Whether the control plane can act on per-role / per-app restart targets.
fn cloud_supports_restart_targets(client: &mut CloudClient) -> bool {
    cloud_has_feature(client, "restart_targets")
}

pub fn restart(
    targets: Vec<String>,
    all_backends: bool,
    clean: bool,
    upgrade: bool,
    surreal: bool,
) -> Result<()> {
    let creds = require_credentials()?;
    let mut client = CloudClient::new(&creds);
    let (slug, pid) = resolve_project_id(&mut client)?;

    let mut roles: std::collections::BTreeSet<String> = Default::default();
    let mut apps: std::collections::BTreeSet<String> = Default::default();
    if surreal {
        roles.insert("surrealdb".to_string());
    }
    if all_backends {
        roles.insert("backend".to_string());
    }

    if !targets.is_empty() {
        // Only fetch when there is something to resolve, so the default
        // `spky restart` keeps working even if /deployment is unhappy.
        let data: serde_json::Value = client
            .get(&format!("/v1/projects/{}/deployment", pid))?
            .into_json()
            .context("Failed to parse deployment response")?;
        let known = deployed_apps(&data);

        for target in &targets {
            let key = target.to_ascii_lowercase();
            // Roles win over app names. The two namespaces only collide if an
            // app is literally called "scheduler" or "ssp", and resolving that
            // to the infra role is both the safer reading and the stable one.
            if let Some((_, role)) = RESTART_ROLE_ALIASES.iter().find(|(a, _)| *a == key) {
                roles.insert((*role).to_string());
                continue;
            }
            match known.get(&key) {
                // Only the app, never its role: roles and apps are additive on
                // the server, so adding `backend` here would restart every
                // backend instead of the one that was named.
                Some(_role) => {
                    apps.insert(key);
                }
                None => {
                    let mut valid: Vec<String> =
                        RESTART_ROLE_ALIASES.iter().map(|(a, _)| a.to_string()).collect();
                    valid.dedup();
                    anyhow::bail!(
                        "Unknown restart target '{}' for '{}'.\n  roles: {}\n  apps:  {}",
                        target,
                        slug,
                        valid.join(", "),
                        if known.is_empty() {
                            "(none running)".to_string()
                        } else {
                            known.keys().cloned().collect::<Vec<_>>().join(", ")
                        }
                    );
                }
            }
        }
    }

    // Check the control plane understands targeting BEFORE queueing anything.
    // An older build accepts `roles`/`apps`, ignores them, and queues the
    // historical scheduler+SSP restart — so detecting this from the response
    // would mean the wrong restart is already in flight.
    let targeted = !roles.is_empty() || !apps.is_empty();
    if targeted && !cloud_supports_restart_targets(&mut client) {
        anyhow::bail!(
            "This Sp00ky Cloud control plane does not support targeted restarts yet, \
             and would restart the scheduler + SSPs instead of: {}\n  \
             Upgrade the control plane, or use `spky restart` (scheduler + SSPs) \
             / `spky restart --surreal` explicitly.",
            {
                let mut parts: Vec<String> = roles.iter().cloned().collect();
                parts.extend(apps.iter().cloned());
                parts.join(" + ")
            }
        );
    }

    // Restarting SurrealDB takes the whole deployment offline for a few
    // seconds, so confirm before pulling the trigger. A single backend does
    // not warrant a prompt — that is the whole point of naming one.
    if roles.contains("surrealdb")
        && !crate::ui::consent(&format!(
            "Restart SurrealDB for '{}'? The deployment will be briefly unavailable (data is preserved).",
            slug
        ))?
    {
        println!("Cancelled.");
        return Ok(());
    }

    // Roles and apps are additive, so the summary is simply both lists. Empty
    // means neither was named, which the control plane resolves to the
    // historical scheduler+SSP set.
    let mut parts: Vec<String> = roles.iter().cloned().collect();
    parts.extend(apps.iter().cloned());
    let summary = if parts.is_empty() {
        "scheduler + SSPs".to_string()
    } else {
        parts.join(" + ")
    };
    let mut flags = Vec::new();
    if clean {
        flags.push("wipe scheduler volume");
    }
    if upgrade {
        flags.push("pull latest images");
    }
    let suffix = if flags.is_empty() {
        String::new()
    } else {
        format!(" ({})", flags.join(", "))
    };
    println!("Restarting {} for '{}'{}...", summary, slug, suffix);

    let mut body = serde_json::json!({ "clean": clean, "upgrade": upgrade, "surreal": surreal });
    // Omit both when empty so the request stays byte-identical to what older
    // CLIs sent, and the control plane's historical default applies.
    if !roles.is_empty() {
        body["roles"] = serde_json::json!(roles.iter().cloned().collect::<Vec<_>>());
    }
    if !apps.is_empty() {
        body["apps"] = serde_json::json!(apps.iter().cloned().collect::<Vec<_>>());
    }

    let resp = client.post(&format!("/v1/projects/{}/restart", pid), &body)?;
    let queued: serde_json::Value = resp.into_json().context("Failed to parse response")?;
    // --upgrade against a role that sp00ky.yml pins restarts it on the pin.
    if let Some(warning) = queued["warning"].as_str() {
        println!("  ▸ Warning: {warning}");
    }

    // The API only queues the request; the worker stops and recreates the
    // containers itself so there is a single writer of container lifecycle.
    println!("  Restart queued. Worker will recreate the containers shortly.");
    Ok(())
}

pub fn destroy(confirm: Option<String>) -> Result<()> {
    let creds = require_credentials()?;
    let mut client = CloudClient::new(&creds);
    let (slug, pid) = resolve_project_id(&mut client)?;

    let confirmed = crate::ui::consent_naming(
        &format!("Destroy project '{slug}'? This cannot be undone."),
        &slug,
        confirm.as_deref(),
    )?;

    if !confirmed {
        println!("Cancelled.");
        return Ok(());
    }

    client.delete(&format!("/v1/projects/{}", pid))?;

    println!("  Destroying project '{}'...", slug);

    // Poll until the project status is "destroyed" or it disappears
    let max_attempts = 60; // ~3 minutes at 3s intervals
    for _ in 0..max_attempts {
        thread::sleep(Duration::from_secs(3));

        match fetch_project(&mut client, &slug)? {
            None => {
                // Project no longer listed — fully removed
                println!("  Project '{}' destroyed.", slug);
                return Ok(());
            }
            Some(project) => {
                let status = project["status"].as_str().unwrap_or("unknown");
                if status == "destroyed" {
                    println!("  Project '{}' destroyed.", slug);
                    return Ok(());
                }
                // Still tearing down, keep polling
            }
        }
    }

    println!("  Destroy is still in progress. Run `spky status` to check.");
    Ok(())
}

/// Accept either a backup id (UUID) or a user-supplied `name`/slug and return
/// the resolved id. UUIDs pass through untouched to avoid a round-trip on the
/// common case. For anything else we fetch `/backups` and match on name, id
/// prefix (first 8 chars shown by `backup list`), or exact id.
fn resolve_backup_id(client: &mut CloudClient, pid: &str, input: &str) -> Result<String> {
    if is_uuid(input) {
        return Ok(input.to_string());
    }

    let resp = client.get(&format!("/v1/projects/{}/backups", pid))?;
    let backups: Vec<serde_json::Value> = resp
        .into_json()
        .context("Failed to list backups while resolving backup name")?;

    let mut by_name: Vec<&serde_json::Value> = backups
        .iter()
        .filter(|b| b["name"].as_str() == Some(input))
        .collect();
    if by_name.len() == 1 {
        return Ok(by_name.remove(0)["id"]
            .as_str()
            .unwrap_or(input)
            .to_string());
    }
    if by_name.len() > 1 {
        bail!(
            "Backup name '{}' is ambiguous — {} backups share this name. Pass the full backup id instead.",
            input,
            by_name.len()
        );
    }

    let mut by_prefix: Vec<&serde_json::Value> = backups
        .iter()
        .filter(|b| {
            b["id"]
                .as_str()
                .map(|id| id.starts_with(input))
                .unwrap_or(false)
        })
        .collect();
    if by_prefix.len() == 1 {
        return Ok(by_prefix.remove(0)["id"]
            .as_str()
            .unwrap_or(input)
            .to_string());
    }
    if by_prefix.len() > 1 {
        bail!(
            "Backup id prefix '{}' is ambiguous — matches {} backups.",
            input,
            by_prefix.len()
        );
    }

    bail!(
        "No backup found matching '{}'. Run `spky backup list` to see available backups.",
        input
    )
}

fn is_uuid(s: &str) -> bool {
    // UUIDs are 36 chars, 8-4-4-4-12 hex with dashes.
    if s.len() != 36 {
        return false;
    }
    let bytes = s.as_bytes();
    for (i, &b) in bytes.iter().enumerate() {
        let expect_dash = matches!(i, 8 | 13 | 18 | 23);
        if expect_dash {
            if b != b'-' {
                return false;
            }
        } else if !b.is_ascii_hexdigit() {
            return false;
        }
    }
    true
}

pub fn backup(action: CloudBackupCommands) -> Result<()> {
    let creds = require_credentials()?;
    let mut client = CloudClient::new(&creds);
    let (slug, pid) = resolve_project_id(&mut client)?;

    match action {
        CloudBackupCommands::List => {
            let resp = client.get(&format!("/v1/projects/{}/backups", pid))?;
            let backups: Vec<serde_json::Value> = resp.into_json()?;
            if backups.is_empty() {
                println!("  No backups found.");
                return Ok(());
            }
            println!(
                "  {:<36}  {:<12}  {:<10}  {}",
                "ID", "STATUS", "SIZE", "CREATED"
            );
            println!("  {}", "-".repeat(80));
            for b in &backups {
                let id = b["id"].as_str().unwrap_or("?");
                let status = b["status"].as_str().unwrap_or("?");
                let size = b["size_bytes"].as_i64().unwrap_or(0);
                let created = b["created_at"].as_str().unwrap_or("?");
                let name = b["name"].as_str().unwrap_or("");
                let size_str = if size > 1_000_000 {
                    format!("{:.1} MB", size as f64 / 1_000_000.0)
                } else if size > 0 {
                    format!("{:.1} KB", size as f64 / 1_000.0)
                } else {
                    "—".to_string()
                };
                let label = if name.is_empty() {
                    id.to_string()
                } else {
                    format!("{} ({})", name, &id[..8])
                };
                println!(
                    "  {:<36}  {:<12}  {:<10}  {}",
                    label,
                    status,
                    size_str,
                    &created[..19]
                );
            }
        }
        CloudBackupCommands::Create { name } => {
            println!("  Creating backup...");
            let body = serde_json::json!({ "name": name });
            let resp = client.post(&format!("/v1/projects/{}/backups", pid), &body)?;
            let result: serde_json::Value = resp.into_json()?;
            println!("  Backup created: {}", result["id"].as_str().unwrap_or("?"));
            println!(
                "  Status: {}",
                result["status"].as_str().unwrap_or("pending")
            );
        }
        CloudBackupCommands::Restore { backup_id, at } => {
            let (backup_id, result, polls) = if let Some(at) = at {
                let at = parse_restore_moment(&at, chrono::Utc::now())?;
                println!("  Restoring to {}...", at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true));
                let resp = client.post(
                    &format!("/v1/projects/{}/backups/restore-to", pid),
                    &serde_json::json!({ "at": at.to_rfc3339_opts(chrono::SecondsFormat::Millis, true) }),
                )?;
                let result: serde_json::Value = resp.into_json()?;
                let backup_id = result["backup_id"].as_str().unwrap_or_default().to_string();
                println!(
                    "  From backup {} (started {}), then the changes recorded after it.",
                    backup_id,
                    result["backup_started"].as_str().unwrap_or("?")
                );
                // Import, replay and, on a VM project, the scheduler's replica:
                // up to 6 hours for a large database.
                (backup_id, result, 6 * 720)
            } else {
                let backup_id = resolve_backup_id(&mut client, &pid, backup_id.as_deref().unwrap_or_default())?;
                println!("  Restoring from backup {}...", backup_id);
                let resp = client.post(
                    &format!("/v1/projects/{}/backups/{}/restore", pid, backup_id),
                    &serde_json::json!({}),
                )?;
                let result: serde_json::Value = resp.into_json()?;
                (backup_id, result, 60)
            };
            let restore_id = result["id"]
                .as_str()
                .or_else(|| result["restore_id"].as_str())
                .unwrap_or(&backup_id)
                .to_string();
            println!("  Restore {} queued. Waiting for completion...", restore_id);

            // Poll until restore completes. Same cadence as backup polling in
            // the Reset flow (5s × 60 = up to 5 minutes; longer to a moment).
            let mut last_status = String::new();
            let mut final_status: Option<String> = None;
            let mut final_error: Option<String> = None;
            for _ in 0..polls {
                thread::sleep(Duration::from_secs(5));
                let status_resp = client.get(&format!(
                    "/v1/projects/{}/backups/{}/restore",
                    pid, backup_id
                ))?;
                let row: serde_json::Value = status_resp.into_json()?;
                let status = row["status"].as_str().unwrap_or("pending").to_string();
                match status.as_str() {
                    "completed" => {
                        if !last_status.is_empty() {
                            println!();
                        }
                        println!("  Restore completed.");
                        final_status = Some(status);
                        break;
                    }
                    "failed" => {
                        if !last_status.is_empty() {
                            println!();
                        }
                        final_error = Some(row["error"].as_str().unwrap_or("unknown").to_string());
                        final_status = Some(status);
                        break;
                    }
                    _ => {
                        if status != last_status {
                            if !last_status.is_empty() {
                                println!();
                            }
                            print!("  [{}]", status);
                            last_status = status;
                        } else {
                            print!(".");
                        }
                        let _ = std::io::Write::flush(&mut std::io::stdout());
                    }
                }
            }

            match final_status.as_deref() {
                Some("completed") => {}
                Some("failed") => {
                    let err = final_error.unwrap_or_else(|| "unknown".to_string());
                    bail!("Restore failed: {}", err);
                }
                _ => bail!("Restore did not complete in time. Check status with `spky backup list`."),
            }

            // Re-run migrations against the restored database.
            println!("  Running migrations...");
            let config_path = std::env::current_dir()?.join("sp00ky.yml");
            let config = backend::load_config(&config_path);

            let deployment = client.get(&format!("/v1/projects/{}/deployment", pid))?;
            let deployment: serde_json::Value = deployment.into_json()?;

            let db_url = deployment["urls"]["surrealdb"]
                .as_str()
                .map(|s| s.to_string())
                .or_else(|| {
                    deployment["surrealdb_ip"]
                        .as_str()
                        .map(|ip| format!("http://{}:8000", ip))
                });
            let db_password = deployment["surrealdb_password"]
                .as_str()
                .or_else(|| deployment["db_password"].as_str())
                .unwrap_or("")
                .to_string();

            if let Some(db_url) = db_url {
                let resolved = config.resolved_surrealdb();
                let schema = config.resolved_schema();
                let config_dir = config_path.parent().unwrap_or(std::path::Path::new("."));
                let migrations_dir = config_dir.join(&schema.migrations);

                if migrations_dir.exists() {
                    let ctx = crate::migration::MigrationContext {
                        environment: crate::migration::MigrationEnvironment::Production,
                        project_dir: config_dir.to_path_buf(),
                        migrations_dir: migrations_dir.clone(),
                        url: db_url.clone(),
                        namespace: resolved.namespace.clone(),
                        database: resolved.database.clone(),
                        username: "root".to_string(),
                        password: db_password.clone(),
                        auth_namespace: None,
                        surrealkit_binary: config.resolved_surrealkit_binary(),
                        internal_schema: None,
                        remote_functions: None,
                        secrets: Some(load_vault_secrets_for_prod()),
                    };
                    match crate::migration::create_engine(ctx).and_then(|e| e.apply()) {
                        Ok(_) => println!("  Migrations complete."),
                        Err(e) => println!("  Migration warning: {:?}", e),
                    }
                } else {
                    println!("  No migrations directory found, skipping.");
                }

                // Re-apply sp00ky-internal schema (meta tables + per-table events).
                // The dump only contains user-table data; without this, the restored
                // DB is missing _00_metadata / _00_query / mutation + delete events
                // and the scheduler/SSP can't bootstrap against it.
                let restore_schema = apply_remote_fns_and_internal_schema(
                    &db_url,
                    &db_password,
                    &deployment,
                    &config,
                    config_path.as_path(),
                    &mut client,
                    &pid,
                    &[],
                );
                if !restore_schema.is_empty() {
                    // The dump carries user-table data only. Without the meta
                    // tables and per-table events the scheduler and SSP cannot
                    // bootstrap against the restored DB at all, so this is not a
                    // completed restore.
                    restore_schema.report("Restore");
                    bail!("restore finished but the internal schema did not apply");
                }
            } else {
                println!("  Warning: could not resolve SurrealDB URL from deployment; skipping migrations.");
            }

            println!();
            println!("  Restore complete.");
        }
        CloudBackupCommands::Delete { backup_id } => {
            let backup_id = resolve_backup_id(&mut client, &pid, &backup_id)?;
            let resp = client.delete(&format!("/v1/projects/{}/backups/{}", pid, backup_id))?;
            if resp.status() == 200 {
                println!("  Backup {} deleted.", backup_id);
            } else {
                bail!("Failed to delete backup");
            }
        }
        CloudBackupCommands::Configure {
            enabled,
            schedule,
            retention,
            keep_hourly,
            keep_daily,
            keep_weekly,
            keep_monthly,
            keep_quarterly,
            keep_yearly,
            recommended,
            point_in_time,
        } => {
            let flags = KeepTiers {
                hourly: keep_hourly,
                daily: keep_daily,
                weekly: keep_weekly,
                monthly: keep_monthly,
                quarterly: keep_quarterly,
                yearly: keep_yearly,
            };
            let (retention, keep) = if recommended {
                (retention.or(Some(0)), flags.or(KeepTiers::RECOMMENDED))
            } else {
                (retention, flags)
            };
            let body = serde_json::json!({
                "enabled": enabled,
                "schedule": schedule,
                "retention": retention,
                "keep": keep.to_json(),
                "point_in_time": point_in_time,
            });
            client.post(&format!("/v1/projects/{}/backups/configure", pid), &body)?;
            println!("  Backup configuration updated.");
            if let Ok(resp) = client.get(&format!("/v1/projects/{}/backups/config", pid)) {
                if let Ok(cfg) = resp.into_json::<serde_json::Value>() {
                    println!("  {}", describe_backup_config(&cfg));
                }
            }
        }
        CloudBackupCommands::Reset { no_backup, confirm } => {
            println!();
            println!("  ╔══════════════════════════════════════════════════════╗");
            println!("  ║  ⚠️  WARNING: DATABASE RESET                        ║");
            println!("  ║                                                      ║");
            println!("  ║  This will PERMANENTLY DELETE all data in the        ║");
            println!("  ║  database and recreate it from scratch.              ║");
            println!("  ║                                                      ║");
            println!("  ║  All user accounts, records, and application         ║");
            println!("  ║  data will be lost. Migrations will be re-applied.   ║");
            println!("  ╚══════════════════════════════════════════════════════╝");
            println!();

            let confirmed = crate::ui::consent_naming(
                &format!("Reset the database of '{slug}'? Every record will be deleted."),
                &slug,
                confirm.as_deref(),
            )?;

            if !confirmed {
                println!("  Cancelled.");
                return Ok(());
            }

            // Offer to create a backup first. A preference, and its default is
            // yes: an unattended reset still takes its backup unless told
            // `--no-backup` in so many words.
            if !no_backup {
                let backup_first = crate::ui::prefer("Create a backup before resetting?", true)?;

                if backup_first {
                    println!("  Creating backup before reset...");
                    let body = serde_json::json!({ "name": "pre-reset-backup" });
                    let resp = client.post(&format!("/v1/projects/{}/backups", pid), &body)?;
                    let result: serde_json::Value = resp.into_json()?;
                    let backup_id = result["id"].as_str().unwrap_or("?").to_string();
                    println!("  Backup {} created. Waiting for completion...", backup_id);

                    // Poll until backup completes
                    for _ in 0..60 {
                        thread::sleep(Duration::from_secs(5));
                        let status_resp = client.get(&format!("/v1/projects/{}/backups", pid))?;
                        let backups: Vec<serde_json::Value> = status_resp.into_json()?;
                        if let Some(b) = backups
                            .iter()
                            .find(|b| b["id"].as_str() == Some(&backup_id))
                        {
                            match b["status"].as_str() {
                                Some("completed") => {
                                    println!("  Backup completed.");
                                    break;
                                }
                                Some("failed") => {
                                    let err = b["error"].as_str().unwrap_or("unknown");
                                    bail!("Backup failed: {}. Aborting reset.", err);
                                }
                                _ => print!("."),
                            }
                        }
                    }
                    println!();
                }
            }

            // Reset the database
            println!("  Resetting database...");
            let resp = client.post(
                &format!("/v1/projects/{}/backups/reset", pid),
                &serde_json::json!({}),
            )?;
            let result: serde_json::Value = resp.into_json()?;
            println!(
                "  Database reset: {}",
                result["status"].as_str().unwrap_or("done")
            );

            // Re-run migrations
            println!("  Running migrations...");
            let config_path = std::env::current_dir()?.join("sp00ky.yml");
            let config = backend::load_config(&config_path);

            if let Some(db_url) = result["surrealdb_ip"].as_str() {
                let resolved = config.resolved_surrealdb();
                let db_password = result
                    .get("db_password")
                    .and_then(|v| v.as_str())
                    .unwrap_or("");

                // Connect directly to SurrealDB internal IP for migrations
                let surreal_url = format!("http://{}:8000", db_url);

                let schema = config.resolved_schema();
                let config_dir = config_path.parent().unwrap_or(std::path::Path::new("."));
                let migrations_dir = config_dir.join(&schema.migrations);

                if migrations_dir.exists() {
                    let ctx = crate::migration::MigrationContext {
                        environment: crate::migration::MigrationEnvironment::Production,
                        project_dir: config_dir.to_path_buf(),
                        migrations_dir: migrations_dir.clone(),
                        url: surreal_url.clone(),
                        namespace: resolved.namespace.clone(),
                        database: resolved.database.clone(),
                        username: "root".to_string(),
                        password: db_password.to_string(),
                        auth_namespace: None,
                        surrealkit_binary: config.resolved_surrealkit_binary(),
                        internal_schema: None,
                        remote_functions: None,
                        secrets: Some(load_vault_secrets_for_prod()),
                    };
                    match crate::migration::create_engine(ctx).and_then(|e| e.apply()) {
                        Ok(_) => println!("  Migrations complete."),
                        Err(e) => println!("  Migration warning: {:?}", e),
                    }
                }

                // Apply remote functions
                if let Some(sched_url) = result["scheduler_url"].as_str() {
                    let surreal_client = if db_password.is_empty() {
                        crate::surreal_client::SurrealClient::new_unauthenticated(
                            &surreal_url,
                            &resolved.namespace,
                            &resolved.database,
                        )
                    } else {
                        crate::surreal_client::SurrealClient::new(
                            &surreal_url,
                            &resolved.namespace,
                            &resolved.database,
                            "root",
                            db_password,
                        )
                    };
                    let mode = config.mode.clone().unwrap_or_default();
                    // Never bake an ephemeral Docker IP — fall back to the stable
                    // DNS alias if the server handed us a raw bridge IP.
                    let fn_endpoint = if is_stable_endpoint_host(endpoint_host(sched_url)) {
                        sched_url.to_string()
                    } else {
                        docker_alias_endpoint(&mode)
                    };
                    // No secret on this path, so impersonation renders its
                    // removal block; the next full deploy restores it.
                    let functions_sql = crate::schema_builder::build_remote_functions_schema(
                        &mode,
                        &fn_endpoint,
                        "",
                        &config.impersonation(),
                    );
                    // Raw execute (not apply_remote_functions_if_changed) on
                    // purpose: `/backups/reset` wipes the DB and this flow does
                    // NOT re-apply the internal schema (internal_schema: None
                    // above), so _00_schema_state doesn't exist here — there's no
                    // stored hash to consult or keep in sync, and the next full
                    // `spky deploy` re-applies (and re-hashes) everything anyway.
                    match surreal_client.execute(&functions_sql) {
                        Ok(_) => println!("  Remote functions applied."),
                        Err(e) => println!("  Warning: remote functions: {:?}", e),
                    }
                }
            }

            println!();
            println!("  Database reset complete.");
        }
    }
    Ok(())
}

fn money(cents: i64) -> String {
    format!("${}.{:02}", cents / 100, cents % 100)
}

/// Prints `GET /v1/billing/payg`'s estimate: every metered line with what is
/// included, the base fee, the total and the spend cap.
fn print_payg_estimate(slug: &str, est: &serde_json::Value) {
    let period = est["period"].as_str().unwrap_or("this month");
    println!("  Pay as you go, {}, {} so far", slug, period);
    println!();
    println!(
        "  {:<18} {:>26} {:>10} {:>9}",
        "", "USED", "INCLUDED", "COST"
    );
    for line in est["lines"].as_array().into_iter().flatten() {
        let metric = line["metric"].as_str().unwrap_or("");
        let quantity = line["quantity"].as_f64().unwrap_or(0.0);
        // The size add-ons only show while the database has that size.
        if metric.starts_with("db_size_") && quantity == 0.0 {
            continue;
        }
        let included = line["included"].as_f64().unwrap_or(0.0);
        println!(
            "  {:<18} {:>26} {:>10} {:>9}",
            line["label"].as_str().unwrap_or(metric),
            format!("{:.2} {}", quantity, line["unit"].as_str().unwrap_or("")),
            if included > 0.0 { format!("{}", included) } else { "-".to_string() },
            money(line["cents"].as_i64().unwrap_or(0)),
        );
    }
    let base = est["base_cents"].as_i64().unwrap_or(0);
    let total = est["total_cents"].as_i64().unwrap_or(0);
    let cap = est["cap_cents"].as_i64().unwrap_or(0);
    println!("  {:<18} {:>26} {:>10} {:>9}", "Base fee", "", "", money(base));
    println!();
    println!(
        "  Total so far {} of a {} spend cap (change it: spky billing cap <dollars>).",
        money(total),
        money(cap)
    );
    if est["stopped"].as_bool() == Some(true) {
        println!("  Stopped at the spend cap: the project is not serving. Raise the cap to start it again.");
    }
}

pub fn billing(action: Option<CloudBillingCommands>) -> Result<()> {
    let creds = require_credentials()?;
    let mut client = CloudClient::new(&creds);

    match action {
        Some(CloudBillingCommands::Usage) => {
            // In a pay-as-you-go project: its month so far, priced.
            if let Some(slug) = project_slug_here() {
                if let Some(project) = fetch_project(&mut client, &slug)? {
                    if project["plan"].as_str() == Some("payg") {
                        let resp = client.get(&format!("/v1/billing/payg?project={}", slug))?;
                        let data: serde_json::Value =
                            resp.into_json().context("Failed to parse usage")?;
                        print_payg_estimate(&slug, &data["estimate"]);
                        return Ok(());
                    }
                }
            }
            let resp = client.get("/v1/billing/usage")?;
            let usage: Vec<serde_json::Value> =
                resp.into_json().context("Failed to parse usage")?;

            if usage.is_empty() {
                println!("No usage data for this billing period.");
                return Ok(());
            }

            println!("{:<20} {:<20} {:>10}", "PROJECT", "METRIC", "TOTAL");
            println!("{}", "-".repeat(52));
            for entry in &usage {
                println!(
                    "{:<20} {:<20} {:>10.2}",
                    entry["project"].as_str().unwrap_or("-"),
                    entry["metric"].as_str().unwrap_or("-"),
                    entry["total"].as_f64().unwrap_or(0.0),
                );
            }
            Ok(())
        }
        Some(CloudBillingCommands::Cap { dollars }) => {
            let slug = resolve_project_slug()?;
            if !dollars.is_finite() || dollars < 10.0 {
                bail!("The spend cap is at least $10, the base fee (got {})", dollars);
            }
            let cents = (dollars * 100.0).round() as i64;
            let resp = client.post(
                "/v1/billing/spend-cap",
                &serde_json::json!({ "project_id": slug, "cap_cents": cents }),
            )?;
            let data: serde_json::Value = resp
                .into_json()
                .context("Failed to parse spend cap response")?;
            println!(
                "  Spend cap of {}: {} a month, base fee included.",
                slug,
                money(cents)
            );
            let est = &data["estimate"];
            if let Some(total) = est["total_cents"].as_i64() {
                println!("  This month so far: {}.", money(total));
                if est["stopped"].as_bool() == Some(true) && total < cents {
                    println!("  It stopped at the old cap and serves again within about 10 minutes.");
                } else if total >= cents {
                    println!("  The bill is already at the new cap: the project stops serving within about 10 minutes.");
                }
            }
            Ok(())
        }
        Some(CloudBillingCommands::ChangePlan) => {
            let slug = resolve_project_slug()?;

            // Get current project info
            let project = fetch_project(&mut client, &slug)?
                .context(format!("Project '{}' not found", slug))?;
            let current_plan = project["plan"].as_str().unwrap_or("starter");
            let current_interval = project["billing_interval"].as_str().unwrap_or("monthly");

            println!("  Current plan: {} ({})", current_plan, current_interval);
            println!();

            // A plan only changes within the project's hosting: pay as you go
            // is the one Cloudflare plan, and moving between Cloudflare and VMs
            // needs a new project. The free plan is retired.
            match current_plan {
                "payg" => {
                    println!("  Pay as you go is the only plan for Cloudflare projects.");
                    println!("  Moving to VM hosting (Pro) needs a new project: `spky project create --plan pro`.");
                    return Ok(());
                }
                "free" => {
                    println!("  The free plan is retired and cannot move to a paid plan yet.");
                    println!("  Create a new project with `spky project create` (pay as you go by default).");
                    return Ok(());
                }
                _ => {}
            }

            // Plan selection (VM plans). Starter is closed (the API refuses it
            // with `plan_closed`, even for a project already on it), so Pro is
            // the one VM plan to move to.
            let new_plan = "pro";
            println!("  Plan: Pro (VMs)");

            // Billing interval selection
            let intervals = vec!["Monthly", "Yearly"];
            let default_interval = if current_interval == "yearly" { 1 } else { 0 };
            let interval_selection = inquire::Select::new("Billing interval:", intervals)
                .with_starting_cursor(default_interval)
                .prompt()
                .context("Failed to select billing interval")?;
            let new_interval = match interval_selection {
                "Yearly" => "yearly",
                _ => "monthly",
            };

            if new_plan == current_plan && new_interval == current_interval {
                println!(
                    "  No changes needed — already on {} ({}).",
                    new_plan, new_interval
                );
                return Ok(());
            }

            let confirm = crate::ui::consent(&format!(
                "Switch to {} ({})? Stripe will handle proration.",
                new_plan, new_interval,
            ))?;

            if !confirm {
                println!("  Cancelled.");
                return Ok(());
            }

            let resp = client.post(
                "/v1/billing/change-plan",
                &serde_json::json!({
                    "project_id": slug,
                    "plan": new_plan,
                    "billing_interval": new_interval,
                }),
            )?;
            let data: serde_json::Value = resp.into_json().context("Failed to parse response")?;
            let status = data["status"].as_str().unwrap_or("unknown");

            if status == "updated" {
                println!("  Plan updated to {} ({}).", new_plan, new_interval);
            } else if status == "no_change" {
                println!("  No changes needed.");
            } else {
                println!("  Response: {}", data);
            }
            Ok(())
        }
        None => {
            let slug = resolve_project_slug()?;

            // A project still waiting for its first payment needs a checkout,
            // not the portal: the tenant may already be a Stripe customer
            // (another project), and the portal cannot start a subscription,
            // so a second project would never activate.
            let pending = fetch_project(&mut client, &slug)?
                .map(|p| p["status"].as_str() == Some("pending_payment"))
                .unwrap_or(false);
            if pending {
                println!("Starting checkout for '{}'...", slug);
                return wait_for_billing(&mut client, &slug);
            }

            // Try portal first, fall back to checkout if no billing account yet
            match client.post("/v1/billing/portal", &serde_json::json!({})) {
                Ok(resp) => {
                    let data: serde_json::Value =
                        resp.into_json().context("Failed to parse response")?;
                    let url = data["url"]
                        .as_str()
                        .context("No billing portal URL in response")?;
                    println!("Billing portal: {}", url);
                    if std::io::stdout().is_terminal() {
                        let _ = open::that(url);
                    }
                }
                Err(_) => {
                    // No billing account — start checkout and wait for payment
                    println!(
                        "No billing account found. Starting checkout for '{}'...",
                        slug
                    );
                    wait_for_billing(&mut client, &slug)?;
                }
            }
            Ok(())
        }
    }
}

// ---------------------------------------------------------------------------
// Team management
// ---------------------------------------------------------------------------

pub fn team(action: CloudTeamCommands) -> Result<()> {
    let creds = require_credentials()?;
    let mut client = CloudClient::new(&creds);

    match action {
        CloudTeamCommands::List => {
            let resp = client.get("/v1/tenants")?;
            let tenants: Vec<serde_json::Value> =
                resp.into_json().context("Failed to parse tenants")?;

            // Find the active tenant (personal or first one)
            let tenant = tenants.first().context("No tenant found")?;
            let tenant_id = tenant["id"].as_str().context("No tenant ID")?;

            let resp = client.get(&format!("/v1/tenants/{}/members", tenant_id))?;
            let members: Vec<serde_json::Value> =
                resp.into_json().context("Failed to parse members")?;

            if members.is_empty() {
                println!("No team members found.");
                return Ok(());
            }

            println!("{:<30} {:<10} {}", "EMAIL", "ROLE", "JOINED");
            println!("{}", "-".repeat(60));
            for member in &members {
                let email = member["email"]
                    .as_str()
                    .or_else(|| member["github_login"].as_str())
                    .unwrap_or("-");
                let role = member["role"].as_str().unwrap_or("-");
                let created = member["created_at"].as_str().unwrap_or("-");
                // Trim the timestamp to just the date portion
                let date = created.split('T').next().unwrap_or(created);
                println!("{:<30} {:<10} {}", email, role, date);
            }
            Ok(())
        }

        CloudTeamCommands::Invite { email } => {
            let resp = client.get("/v1/tenants")?;
            let tenants: Vec<serde_json::Value> =
                resp.into_json().context("Failed to parse tenants")?;
            let tenant = tenants.first().context("No tenant found")?;
            let tenant_id = tenant["id"].as_str().context("No tenant ID")?;

            // Check if vault exists and prompt for passphrase to transfer vault key
            let vault_resp = client.get("/v1/vault/status")?;
            let vault_status: serde_json::Value = vault_resp.into_json().unwrap_or_default();
            let vault_initialized = vault_status["initialized"].as_bool().unwrap_or(false);

            let mut body = serde_json::json!({
                "email": email,
                "role": "member",
            });

            if vault_initialized && is_interactive() {
                let dk = get_derived_key(&mut client)?;
                body["derived_key"] = serde_json::Value::String(dk);
            }

            client.post(&format!("/v1/tenants/{}/invitations", tenant_id), &body)?;

            println!("  Invitation sent to {}.", email);
            println!("  They will receive an email with a link to accept.");
            Ok(())
        }

        CloudTeamCommands::Invitations => {
            let resp = client.get("/v1/tenants")?;
            let tenants: Vec<serde_json::Value> =
                resp.into_json().context("Failed to parse tenants")?;
            let tenant = tenants.first().context("No tenant found")?;
            let tenant_id = tenant["id"].as_str().context("No tenant ID")?;

            let resp = client.get(&format!("/v1/tenants/{}/invitations", tenant_id))?;
            let invitations: Vec<serde_json::Value> =
                resp.into_json().context("Failed to parse invitations")?;

            if invitations.is_empty() {
                println!("No pending invitations.");
                return Ok(());
            }

            println!(
                "{:<30} {:<10} {:<12} {}",
                "EMAIL", "ROLE", "STATUS", "EXPIRES"
            );
            println!("{}", "-".repeat(70));
            for inv in &invitations {
                let email = inv["email"].as_str().unwrap_or("-");
                let role = inv["role"].as_str().unwrap_or("-");
                let status = inv["status"].as_str().unwrap_or("-");
                let expires = inv["expires_at"].as_str().unwrap_or("-");
                let date = expires.split('T').next().unwrap_or(expires);
                println!("{:<30} {:<10} {:<12} {}", email, role, status, date);
            }
            Ok(())
        }

        CloudTeamCommands::Revoke { email } => {
            let resp = client.get("/v1/tenants")?;
            let tenants: Vec<serde_json::Value> =
                resp.into_json().context("Failed to parse tenants")?;
            let tenant = tenants.first().context("No tenant found")?;
            let tenant_id = tenant["id"].as_str().context("No tenant ID")?;

            // Find the invitation by email
            let resp = client.get(&format!("/v1/tenants/{}/invitations", tenant_id))?;
            let invitations: Vec<serde_json::Value> =
                resp.into_json().context("Failed to parse invitations")?;

            let inv = invitations
                .iter()
                .find(|i| i["email"].as_str() == Some(&email))
                .context(format!("No pending invitation found for '{}'", email))?;

            let inv_id = inv["id"].as_str().context("No invitation ID")?;

            client.delete(&format!("/v1/tenants/{}/invitations/{}", tenant_id, inv_id))?;
            println!("  Invitation for {} has been revoked.", email);
            Ok(())
        }

        CloudTeamCommands::Remove { email } => {
            let resp = client.get("/v1/tenants")?;
            let tenants: Vec<serde_json::Value> =
                resp.into_json().context("Failed to parse tenants")?;
            let tenant = tenants.first().context("No tenant found")?;
            let tenant_id = tenant["id"].as_str().context("No tenant ID")?;

            // Find the member by email
            let resp = client.get(&format!("/v1/tenants/{}/members", tenant_id))?;
            let members: Vec<serde_json::Value> =
                resp.into_json().context("Failed to parse members")?;

            let member = members
                .iter()
                .find(|m| {
                    m["email"].as_str() == Some(&email)
                        || m["github_login"].as_str() == Some(&email)
                })
                .context(format!("No member found with email '{}'", email))?;

            let member_id = member["id"].as_str().context("No member ID")?;

            if is_interactive() {
                let confirm = crate::ui::consent(&format!(
                    "Remove {} from the team? This revokes all access immediately.",
                    email,
                ))?;

                if !confirm {
                    println!("  Cancelled.");
                    return Ok(());
                }
            }

            client.delete(&format!("/v1/tenants/{}/members/{}", tenant_id, member_id))?;
            println!("  {} has been removed from the team.", email);
            Ok(())
        }

        CloudTeamCommands::Rename { name } => {
            let resp = client.get("/v1/tenants")?;
            let tenants: Vec<serde_json::Value> =
                resp.into_json().context("Failed to parse tenants")?;
            let tenant = tenants.first().context("No tenant found")?;
            let tenant_id = tenant["id"].as_str().context("No tenant ID")?;
            let current_name = tenant["name"].as_str().unwrap_or("-");

            let new_name = match name {
                Some(n) => n,
                None => {
                    println!("  Current name: {}", current_name);
                    inquire::Text::new("New tenant name:")
                        .prompt()
                        .context("Failed to read name")?
                }
            };

            let resp = client.patch(
                &format!("/v1/tenants/{}", tenant_id),
                &serde_json::json!({ "name": new_name }),
            )?;
            let updated: serde_json::Value =
                resp.into_json().context("Failed to parse response")?;
            println!(
                "  Tenant renamed to '{}'.",
                updated["name"].as_str().unwrap_or(&new_name)
            );
            Ok(())
        }
    }
}

// ---------------------------------------------------------------------------
// Vault passphrase reset
// ---------------------------------------------------------------------------

fn vault(action: CloudVaultCommands) -> Result<()> {
    let creds = require_credentials()?;
    let mut client = CloudClient::new(&creds);

    // Get tenant ID (same pattern as team())
    let resp = client.get("/v1/tenants")?;
    let tenants: Vec<serde_json::Value> = resp.into_json().context("Failed to parse tenants")?;
    let tenant = tenants.first().context("No tenant found")?;
    let tenant_id = tenant["id"].as_str().context("No tenant ID")?;

    match action {
        CloudVaultCommands::RequestReset => {
            client.post(
                &format!("/v1/tenants/{}/vault-resets", tenant_id),
                &serde_json::json!({}),
            )?;
            println!("  Reset request submitted.");
            println!("  Your team admin(s) have been notified by email.");
            Ok(())
        }

        CloudVaultCommands::ApproveReset { email } => {
            // List pending resets and find the one for this email
            let resp = client.get(&format!("/v1/tenants/{}/vault-resets", tenant_id))?;
            let resets: Vec<serde_json::Value> =
                resp.into_json().context("Failed to parse reset requests")?;

            let reset = resets
                .iter()
                .find(|r| {
                    r["email"].as_str() == Some(&email) && r["status"].as_str() == Some("pending")
                })
                .context(format!("No pending reset request found for '{}'", email))?;

            let reset_id = reset["id"].as_str().context("No reset ID")?;

            let dk = get_derived_key(&mut client)?;

            client.post(
                &format!(
                    "/v1/tenants/{}/vault-resets/{}/approve",
                    tenant_id, reset_id
                ),
                &serde_json::json!({ "derived_key": dk }),
            )?;

            println!("  Reset approved for {}.", email);
            println!("  They have been notified by email and can now set a new passphrase.");
            Ok(())
        }

        CloudVaultCommands::CompleteReset => {
            // Check if we have an approved reset
            let resp = client.get(&format!("/v1/tenants/{}/vault-resets/mine", tenant_id))?;
            let reset: serde_json::Value =
                resp.into_json().context("Failed to parse reset status")?;

            let status = reset["status"].as_str().unwrap_or("");
            if status == "pending" {
                println!("  Your reset request is still pending admin approval.");
                println!(
                    "  Ask a team admin to run: spky env reset approve <your-email>"
                );
                return Ok(());
            }
            if status != "approved" {
                bail!("No approved reset request found. Request one first with: spky env reset request");
            }

            // Prompt for new passphrase
            let passphrase = inquire::Password::new("New vault passphrase:")
                .with_display_mode(inquire::PasswordDisplayMode::Masked)
                .prompt()
                .context("Failed to read passphrase")?;

            if passphrase.is_empty() {
                bail!("Passphrase cannot be empty.");
            }

            let confirm = inquire::Password::new("Confirm passphrase:")
                .with_display_mode(inquire::PasswordDisplayMode::Masked)
                .without_confirmation()
                .prompt()
                .context("Failed to read confirmation")?;

            if passphrase != confirm {
                bail!("Passphrases do not match.");
            }

            let salt_hex = generate_salt();
            let salt = hex::decode(&salt_hex).context("Invalid salt")?;
            println!("Deriving encryption key...");
            let dk = derive_key(&passphrase, &salt)?;

            client.post(
                &format!("/v1/tenants/{}/vault-resets/complete", tenant_id),
                &serde_json::json!({ "derived_key": dk, "salt": salt_hex }),
            )?;

            // Update cached derived key if it exists
            if load_cached_derived_key().is_some() {
                save_cached_derived_key(&dk)?;
                println!("  Cached derived key updated.");
            } else if is_interactive() {
                let cache = crate::ui::prefer("Cache derived key locally in ~/.sp00ky/?", true).unwrap_or(false);
                if cache {
                    save_cached_derived_key(&dk)?;
                }
            }

            println!("  Vault passphrase has been reset successfully.");
            Ok(())
        }

        CloudVaultCommands::ListResets => {
            let resp = client.get(&format!("/v1/tenants/{}/vault-resets", tenant_id))?;
            let resets: Vec<serde_json::Value> =
                resp.into_json().context("Failed to parse reset requests")?;

            if resets.is_empty() {
                println!("No pending vault reset requests.");
                return Ok(());
            }

            println!("{:<30} {:<12} {}", "EMAIL", "STATUS", "REQUESTED");
            println!("{}", "-".repeat(60));
            for reset in &resets {
                let email = reset["email"].as_str().unwrap_or("-");
                let status = reset["status"].as_str().unwrap_or("-");
                let created = reset["created_at"].as_str().unwrap_or("-");
                let date = created.split('T').next().unwrap_or(created);
                println!("{:<30} {:<12} {}", email, status, date);
            }
            Ok(())
        }
    }
}

pub fn keys(action: CloudKeyCommands) -> Result<()> {
    let creds = require_credentials()?;
    let mut client = CloudClient::new(&creds);

    match action {
        CloudKeyCommands::Create => {
            let resp = client.post("/v1/auth/keys", &serde_json::json!({}))?;
            let data: serde_json::Value = resp.into_json()?;
            let key = data["key"].as_str().unwrap_or("");
            let id = data["id"].as_str().unwrap_or("");
            println!("API key created:");
            println!("  Key: {}", key);
            println!("  ID:  {}", id);
            println!();
            println!("  Save this key — it won't be shown again.");
            println!("  Use it in CI/CD: export SPOOKY_API_KEY={}", key);
        }
        CloudKeyCommands::List => {
            let resp = client.get("/v1/auth/keys")?;
            let data: Vec<serde_json::Value> = resp.into_json()?;
            if data.is_empty() {
                println!("No API keys found. Create one with `spky token create`.");
            } else {
                println!("{:<38} {:<24} {}", "ID", "PREFIX", "CREATED");
                for key in &data {
                    println!(
                        "{:<38} {:<24} {}",
                        key["id"].as_str().unwrap_or("-"),
                        key["prefix"].as_str().unwrap_or("-"),
                        key["created_at"].as_str().unwrap_or("-"),
                    );
                }
            }
        }
        CloudKeyCommands::Revoke { id } => {
            client.delete(&format!("/v1/auth/keys/{}", id))?;
            println!("API key {} revoked.", id);
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn print_deployment_details(data: &serde_json::Value) {
    let on_cloudflare = data.pointer("/image_versions/ssp-cf").is_some();
    if let Some(dep) = data.get("deployment") {
        println!(
            "  Deployment v{} — {}",
            dep["version"].as_u64().unwrap_or(0),
            dep["status"].as_str().unwrap_or("unknown")
        );
        if let Some(err) = dep["error"].as_str() {
            println!("  Error: {}", err);
        }
    }

    // Collect component versions from /api/spooky (keyed by entity name)
    let mut component_versions: std::collections::HashMap<String, (String, String)> =
        std::collections::HashMap::new();
    // The scheduler's e2e sync heartbeat, if it reports one.
    let mut heartbeat: Option<serde_json::Value> = None;
    if let Some(db_url) = data
        .get("urls")
        .and_then(|u| u.get("surrealdb"))
        .and_then(|v| v.as_str())
    {
        let config_path = std::env::current_dir()
            .unwrap_or_default()
            .join("sp00ky.yml");
        let config = backend::load_config(&config_path);
        let resolved = config.resolved_surrealdb();
        let spooky_url = format!(
            "{}/api/{}/{}/spooky",
            db_url, resolved.namespace, resolved.database
        );
        if let Ok(resp) = ureq::get(&spooky_url)
            .timeout(std::time::Duration::from_secs(5))
            .call()
        {
            if let Ok(entities) = resp.into_json::<Vec<serde_json::Value>>() {
                for entity in &entities {
                    let name = entity["entity"].as_str().unwrap_or("").to_string();
                    let ver = entity["version"].as_str().unwrap_or("-").to_string();
                    let st = entity["status"].as_str().unwrap_or("-").to_string();
                    if name == "scheduler" {
                        heartbeat = entity.get("heartbeat").cloned();
                    }
                    if !name.is_empty() {
                        component_versions.insert(name, (ver, st));
                    }
                }
            }
        }
    }

    // Collect URL endpoints keyed by role
    let urls: std::collections::HashMap<String, String> = data
        .get("urls")
        .and_then(|v| v.as_object())
        .map(|m| {
            m.iter()
                .map(|(k, v)| (k.clone(), v.as_str().unwrap_or("-").to_string()))
                .collect()
        })
        .unwrap_or_default();

    // Print unified table
    if let Some(vms) = data.get("vms").and_then(|v| v.as_array()) {
        if !vms.is_empty() {
            println!();
            println!(
                "  {:<14} {:<18} {:<22} {:<12} {}",
                "ROLE", "IP", "VERSION", "STATUS", "E2E"
            );
            println!("  {}", "─".repeat(78));

            for vm in vms {
                let role = vm["role"].as_str().unwrap_or("-");
                let ip = vm["internal_ip"].as_str().unwrap_or("-");
                let vm_status = vm["status"].as_str().unwrap_or("-");

                // Look up version from component data, fall back to image_hash
                let name = vm["name"].as_str().unwrap_or(role);
                let component_ver = component_versions
                    .get(role)
                    .or_else(|| component_versions.get(name))
                    .map(|(v, _)| v.as_str())
                    .filter(|v| *v != "-");
                let version = if let Some(v) = component_ver {
                    v.to_string()
                } else {
                    let raw_hash = vm["image_hash"]
                        .as_str()
                        .or_else(|| {
                            vm.get("metadata")
                                .and_then(|m| m.get("image_hash"))
                                .and_then(|v| v.as_str())
                        })
                        .unwrap_or("-");
                    if raw_hash.len() > 12 && raw_hash != "-" {
                        let h = raw_hash.trim_start_matches("sha256:");
                        format!("{}…", &h[..12.min(h.len())])
                    } else {
                        raw_hash.to_string()
                    }
                };

                // The container being up says nothing about the service being
                // able to do its job. Prefer what the component reports about
                // itself, and for the scheduler let a failing end-to-end
                // heartbeat override both: a probe that cannot round-trip
                // through the sync pipeline means writes are not reaching
                // clients, however healthy the process looks.
                let reported = component_versions
                    .get(role)
                    .or_else(|| component_versions.get(name))
                    .map(|(_, st)| st.as_str())
                    .filter(|st| *st != "-");
                let hb = if role == "scheduler" { heartbeat.as_ref() } else { None };
                let hb_enabled = hb.and_then(|h| h["enabled"].as_bool()).unwrap_or(false);
                let hb_stale = hb.and_then(|h| h["stale"].as_bool()).unwrap_or(false);
                let hb_fails = hb.and_then(|h| h["consecutive_failures"].as_u64()).unwrap_or(0);
                let hb_ms = hb.and_then(|h| h["last_e2e_ms"].as_u64());
                // Blocked: nothing failed, but there is nothing to measure —
                // no ready SSPs means no client is receiving changes, so the
                // last latency describes a stack that is not serving anyone.
                let hb_blocked = hb.and_then(|h| h["blocked"].as_bool()).unwrap_or(false);
                let hb_block_reason = hb.and_then(|h| h["blocked_reason"].as_str());

                let (status_text, health) = if vm_status != "running" {
                    (vm_status.to_string(), vm_status)
                } else if hb_enabled && hb_blocked {
                    (
                        format!("degraded ({})", hb_block_reason.unwrap_or("e2e blocked")),
                        "degraded",
                    )
                } else if hb_enabled && hb_stale {
                    // No successful probe inside the grace window: the pipeline
                    // is not carrying changes, so the scheduler is not serving
                    // its purpose even though it answers HTTP.
                    ("degraded (e2e)".to_string(), "degraded")
                } else if hb_enabled && hb_fails > 0 {
                    (format!("degraded ({hb_fails} failed)"), "degraded")
                } else {
                    (reported.unwrap_or(vm_status).to_string(), vm_status)
                };

                let icon = match health {
                    "running" => "\x1b[32m●\x1b[0m",
                    "starting" => "\x1b[33m◐\x1b[0m",
                    "degraded" => "\x1b[33m▲\x1b[0m",
                    "failed" => "\x1b[31m✗\x1b[0m",
                    "stopped" => "\x1b[90m○\x1b[0m",
                    _ => "\x1b[90m·\x1b[0m",
                };

                // Latency column: only the scheduler measures one. `timeout`
                // rather than a stale number, so a frozen reading can never
                // read as a healthy one.
                let e2e = if !hb_enabled {
                    "-".to_string()
                } else if hb_blocked {
                    "\x1b[33mblocked\x1b[0m".to_string()
                } else if hb_stale {
                    "\x1b[31mtimeout\x1b[0m".to_string()
                } else {
                    match hb_ms {
                        Some(ms) => format!("{ms}ms"),
                        None => "-".to_string(),
                    }
                };

                println!(
                    "  {} {:<13} {:<18} {:<22} {:<12} {}",
                    icon, role, ip, version, status_text, e2e,
                );
            }

            // A Cloudflare project runs no scheduler and its SSP is a Worker,
            // so there is no container version to compare (only a pay-as-you-go
            // project's own database shows in the table).
            if !on_cloudflare {
                report_version_skew(&component_versions, &pinned_release_roles(&data));
            }
        }
    }

    // Dedicated machines: not containers of the deployment, so a table of their
    // own. The IP is the machine's public address (the forwarder on the core
    // host proxies to it); `serving` marks the generation traffic goes to.
    if let Some(machines) = data.get("machines").and_then(|v| v.as_array()) {
        if !machines.is_empty() {
            println!();
            println!(
                "  {:<14} {:<18} {:<10} {:<14} {}",
                "MACHINE", "IP", "TYPE", "STATUS", "BACKEND"
            );
            println!("  {}", "─".repeat(78));
            for m in machines {
                let status = m["status"].as_str().unwrap_or("-");
                let phase = m["phase"].as_str().unwrap_or(status);
                let icon = match (status, phase) {
                    ("running", "serving") => "\x1b[32m●\x1b[0m",
                    ("running", _) => "\x1b[33m▲\x1b[0m",
                    ("starting", _) => "\x1b[33m◐\x1b[0m",
                    ("failed", _) => "\x1b[31m✗\x1b[0m",
                    ("stopped", _) => "\x1b[90m○\x1b[0m",
                    _ => "\x1b[90m·\x1b[0m",
                };
                // Retired generations are noise once the swap is done.
                if phase == "replaced" {
                    continue;
                }
                let name = format!(
                    "{} g{}",
                    m["name"].as_str().unwrap_or("-"),
                    m["generation"].as_u64().unwrap_or(0)
                );
                let machine_type = format!(
                    "{} {}",
                    m["server_type"].as_str().unwrap_or("-"),
                    m["location"].as_str().unwrap_or("")
                );
                let ip = m["ip"].as_str().filter(|s| !s.is_empty()).unwrap_or("-");
                println!(
                    "  {} {:<13} {:<18} {:<10} {:<14} {}",
                    icon,
                    name,
                    ip,
                    machine_type.trim(),
                    phase,
                    m["backend"].as_str().unwrap_or("-"),
                );
                if let Some(err) = m["last_error"].as_str().filter(|e| !e.is_empty()) {
                    println!("    \x1b[31m{}\x1b[0m", err);
                }
                // Each app on the machine as its agent last reported it: they
                // are updated one by one, in place, so one can be failing
                // while the others and the machine are fine.
                for app in m["apps"].as_array().into_iter().flatten() {
                    let state = app["state"].as_str().unwrap_or("-");
                    let healthy = app["healthy"].as_bool().unwrap_or(false);
                    let (icon, word) = match (state, healthy) {
                        ("running", true) => ("\x1b[32m●\x1b[0m", "running"),
                        ("running", false) => ("\x1b[33m▲\x1b[0m", "not answering"),
                        ("starting", _) => ("\x1b[33m◐\x1b[0m", "starting"),
                        ("failed", _) => ("\x1b[31m✗\x1b[0m", "failed, previous version kept"),
                        _ => ("\x1b[90m·\x1b[0m", state),
                    };
                    println!("      {} {:<20} {}", icon, app["name"].as_str().unwrap_or("-"), word);
                    if let Some(err) = app["error"].as_str().filter(|e| !e.is_empty()) {
                        let first = err.lines().next().unwrap_or(err);
                        println!("        \x1b[31m{}\x1b[0m", first);
                    }
                }
            }
        }
    }

    // Print public endpoints (skip internal ssp/scheduler URLs)
    let public_urls: Vec<_> = urls
        .iter()
        .filter(|(name, url)| {
            url.starts_with("http") && !matches!(name.as_str(), "ssp" | "scheduler")
        })
        .collect();
    if !public_urls.is_empty() {
        println!();
        println!("  \x1b[90mEndpoints:\x1b[0m");
        for (name, url) in &public_urls {
            println!("    \x1b[90m{}\x1b[0m {}", name, url);
        }
    }

    // Print spooky status endpoint
    if let Some(db_url) = urls.get("surrealdb").filter(|_| !on_cloudflare) {
        if db_url.starts_with("http") {
            let config_path = std::env::current_dir()
                .unwrap_or_default()
                .join("sp00ky.yml");
            let config = backend::load_config(&config_path);
            let resolved = config.resolved_surrealdb();
            println!(
                "    \x1b[90mstatus\x1b[0m {}/api/{}/{}/spooky",
                db_url, resolved.namespace, resolved.database
            );
        }
    }
}

// ---------------------------------------------------------------------------
// Link (GitHub auto-deploy)
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Custom domains
// ---------------------------------------------------------------------------

pub fn domain(action: CloudDomainCommands) -> Result<()> {
    match action {
        CloudDomainCommands::Add { domain, app, status } => domain_add(domain, app, status),
        CloudDomainCommands::List => domain_list(),
        CloudDomainCommands::Remove { domain } => domain_remove(domain),
    }
}

fn domain_add(domain: String, app: Option<String>, status: bool) -> Result<()> {
    let creds = ensure_login()?;
    let mut client = CloudClient::new(&creds);
    let (_slug, pid) = resolve_project_id(&mut client)?;

    // A status domain attaches to the project's status page, not an app, so the
    // `app` flag is ignored server-side for kind=status.
    let kind = if status { "status" } else { "app" };
    let resp = client.post(
        &format!("/v1/projects/{}/domains", pid),
        &serde_json::json!({ "domain": domain, "app": app.unwrap_or_default(), "kind": kind }),
    )?;
    let data: serde_json::Value = resp.into_json()?;

    println!(
        "Connecting {} → {} ({})",
        data["domain"].as_str().unwrap_or(&domain),
        data["target_name"].as_str().unwrap_or("app"),
        data["target_kind"].as_str().unwrap_or("frontend"),
    );
    println!();
    println!("Add these DNS records at your registrar:");
    if let Some(records) = data["records"].as_array() {
        for rec in records {
            println!(
                "  {:<6} {}  →  {}",
                rec["type"].as_str().unwrap_or("?"),
                rec["name"].as_str().unwrap_or("?"),
                rec["value"].as_str().unwrap_or("?"),
            );
        }
    }
    println!();
    println!(
        "Status: {} (checking automatically — run `spky domain list` to track)",
        data["status"].as_str().unwrap_or("pending_dns")
    );
    Ok(())
}

fn domain_list() -> Result<()> {
    let creds = require_credentials()?;
    let mut client = CloudClient::new(&creds);
    let (_slug, pid) = resolve_project_id(&mut client)?;

    let resp = client.get(&format!("/v1/projects/{}/domains", pid))?;
    let data: Vec<serde_json::Value> = resp.into_json()?;
    if data.is_empty() {
        println!("No custom domains. Connect one with `spky domain add <domain>`.");
        return Ok(());
    }

    println!("{:<34} {:<12} {:<8} {}", "DOMAIN", "STATUS", "→", "TARGET");
    for d in &data {
        let status = d["status"].as_str().unwrap_or("-");
        let dot = match status {
            "active" => "\x1b[32m●\x1b[0m", // green
            "failed" => "\x1b[31m●\x1b[0m", // red
            _ => "\x1b[33m◐\x1b[0m",        // yellow (pending/verifying)
        };
        println!(
            "{:<34} {} {:<10} {} {}",
            d["domain"].as_str().unwrap_or("-"),
            dot,
            status,
            "→",
            d["target_name"].as_str().unwrap_or("-"),
        );
        if let Some(err) = d["verification_error"].as_str() {
            if !err.is_empty() {
                println!("  └ {}", err);
            }
        }
        // Until active, show the DNS records the user still needs to create.
        if status != "active" {
            if let Some(records) = d["validation_records"].as_array() {
                if !records.is_empty() {
                    println!("  Add these DNS records at your registrar:");
                    for rec in records {
                        println!(
                            "    {:<6} {}  →  {}",
                            rec["type"].as_str().unwrap_or("?"),
                            rec["name"].as_str().unwrap_or("?"),
                            rec["value"].as_str().unwrap_or("?"),
                        );
                    }
                }
            }
        }
    }
    Ok(())
}

fn domain_remove(domain: String) -> Result<()> {
    let creds = ensure_login()?;
    let mut client = CloudClient::new(&creds);
    let (_slug, pid) = resolve_project_id(&mut client)?;

    client.delete(&format!("/v1/projects/{}/domains/{}", pid, domain))?;
    println!("Disconnected {}.", domain);
    Ok(())
}

const NOTICE_TYPES: &[&str] = &[
    "investigating",
    "identified",
    "resolved",
    "maintenance",
    "update",
];

pub fn notice(
    message: Option<String>,
    notice_type: String,
    timeout: String,
    action: Option<NoticeCommands>,
) -> Result<()> {
    match action {
        Some(NoticeCommands::List) => notice_list(),
        Some(NoticeCommands::Remove { id }) => notice_remove(id),
        None => {
            let msg = message.ok_or_else(|| {
                anyhow::anyhow!(
                    "Provide a message, e.g. `spky notice \"We are investigating...\"` \
                     (or `spky notice list` / `spky notice remove <id>`)."
                )
            })?;
            notice_post(msg, notice_type, timeout)
        }
    }
}

fn notice_post(message: String, notice_type: String, timeout: String) -> Result<()> {
    let t = notice_type.to_lowercase();
    if !NOTICE_TYPES.contains(&t.as_str()) {
        anyhow::bail!(
            "Invalid --type '{}'. Valid types: {}",
            notice_type,
            NOTICE_TYPES.join(", ")
        );
    }
    let dur = humantime::parse_duration(timeout.trim())
        .map_err(|_| anyhow::anyhow!("Invalid --timeout '{}'. Use durations like 30m, 2h, 7d.", timeout))?;

    let creds = ensure_login()?;
    let mut client = CloudClient::new(&creds);
    let (slug, pid) = resolve_project_id(&mut client)?;

    let resp = client.post(
        &format!("/v1/projects/{}/notices", pid),
        &serde_json::json!({ "type": t, "body": message, "expires_in_seconds": dur.as_secs() }),
    )?;
    let data: serde_json::Value = resp.into_json()?;

    println!("Posted {} notice.", t);
    println!("  id:      {}", data["id"].as_str().unwrap_or("?"));
    println!("  expires: {}", data["expires_at"].as_str().unwrap_or("-"));
    println!("  page:    {}/v1/uptime/{}", api_base_url(), slug);
    Ok(())
}

fn notice_list() -> Result<()> {
    let creds = require_credentials()?;
    let mut client = CloudClient::new(&creds);
    let (_slug, pid) = resolve_project_id(&mut client)?;

    let resp = client.get(&format!("/v1/projects/{}/notices", pid))?;
    let data: Vec<serde_json::Value> = resp.into_json()?;
    if data.is_empty() {
        println!("No active notices. Post one with `spky notice \"<message>\"`.");
        return Ok(());
    }

    println!("{:<38} {:<15} {:<18} {}", "ID", "TYPE", "EXPIRES", "MESSAGE");
    for n in &data {
        let t = n["type"].as_str().unwrap_or("-");
        let dot = match t {
            "resolved" => "\x1b[32m●\x1b[0m",                      // green
            "investigating" | "identified" => "\x1b[33m●\x1b[0m", // yellow
            "maintenance" => "\x1b[34m●\x1b[0m",                   // blue
            _ => "\x1b[90m●\x1b[0m",                               // grey (update)
        };
        let expires = n["expires_at"]
            .as_str()
            .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
            .map(|dt| {
                dt.with_timezone(&chrono::Local)
                    .format("%Y-%m-%d %H:%M")
                    .to_string()
            })
            .unwrap_or_else(|| "-".into());
        println!(
            "{:<38} {} {:<13} {:<18} {}",
            n["id"].as_str().unwrap_or("-"),
            dot,
            t,
            expires,
            n["body"].as_str().unwrap_or("-"),
        );
    }
    Ok(())
}

fn notice_remove(id: String) -> Result<()> {
    let creds = ensure_login()?;
    let mut client = CloudClient::new(&creds);
    let (_slug, pid) = resolve_project_id(&mut client)?;

    client.delete(&format!("/v1/projects/{}/notices/{}", pid, id))?;
    println!("Removed notice {}.", id);
    Ok(())
}

pub fn link(action: CloudLinkCommands) -> Result<()> {
    match action {
        CloudLinkCommands::Setup => link_setup(),
        CloudLinkCommands::Status => link_status(),
        CloudLinkCommands::Settings {
            branch,
            auto_deploy,
            config_path,
        } => link_settings(branch, auto_deploy, config_path),
        CloudLinkCommands::Unlink => link_unlink(),
        CloudLinkCommands::Trigger => link_trigger(),
        CloudLinkCommands::Runs => link_runs(),
    }
}

/// Detect the current git branch (e.g. "develop"). Returns None outside a repo
/// or in detached-HEAD state.
fn detect_git_branch() -> Option<String> {
    let out = std::process::Command::new("git")
        .args(["rev-parse", "--abbrev-ref", "HEAD"])
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let b = String::from_utf8_lossy(&out.stdout).trim().to_string();
    if b.is_empty() || b == "HEAD" {
        None
    } else {
        Some(b)
    }
}

/// Git repo top-level directory, falling back to the current directory.
fn git_repo_root() -> PathBuf {
    if let Ok(out) = std::process::Command::new("git")
        .args(["rev-parse", "--show-toplevel"])
        .output()
    {
        if out.status.success() {
            let p = String::from_utf8_lossy(&out.stdout).trim().to_string();
            if !p.is_empty() {
                return PathBuf::from(p);
            }
        }
    }
    std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."))
}

/// Scan the repo for sp00ky.yml/.yaml manifests, returning paths relative to
/// `root` (forward-slashed). Skips common noise directories.
fn find_manifest_candidates(root: &std::path::Path) -> Vec<String> {
    fn walk(dir: &std::path::Path, root: &std::path::Path, out: &mut Vec<String>, depth: usize) {
        if depth > 6 {
            return;
        }
        let entries = match fs::read_dir(dir) {
            Ok(e) => e,
            Err(_) => return,
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let name = entry.file_name().to_string_lossy().to_string();
            if path.is_dir() {
                if matches!(
                    name.as_str(),
                    ".git"
                        | "node_modules"
                        | "target"
                        | "dist"
                        | "build"
                        | ".next"
                        | "vendor"
                        | ".sp00ky"
                ) {
                    continue;
                }
                walk(&path, root, out, depth + 1);
            } else if name == "sp00ky.yml" || name == "sp00ky.yaml" {
                if let Ok(rel) = path.strip_prefix(root) {
                    out.push(rel.to_string_lossy().replace('\\', "/"));
                }
            }
        }
    }
    let mut out = Vec::new();
    walk(root, root, &mut out, 0);
    out.sort();
    out
}

/// Autodetect branch + manifest path for `link setup`. Auto-accepts detected
/// values; only prompts when ambiguous (multiple manifests) or detection fails.
fn autodetect_link_settings() -> (String, String) {
    let root = git_repo_root();

    let branch = match detect_git_branch() {
        Some(b) => b,
        None => {
            if is_interactive() {
                inquire::Text::new("Branch to deploy from:")
                    .with_default("main")
                    .prompt()
                    .unwrap_or_else(|_| "main".to_string())
            } else {
                "main".to_string()
            }
        }
    };

    let candidates = find_manifest_candidates(&root);
    let config_path = match candidates.len() {
        1 => candidates[0].clone(),
        0 => {
            if is_interactive() {
                inquire::Text::new("Path to sp00ky.yml:")
                    .with_default("sp00ky.yml")
                    .prompt()
                    .unwrap_or_else(|_| "sp00ky.yml".to_string())
            } else {
                "sp00ky.yml".to_string()
            }
        }
        _ => {
            if is_interactive() {
                inquire::Select::new("Multiple sp00ky.yml found — pick one:", candidates.clone())
                    .prompt()
                    .unwrap_or_else(|_| candidates[0].clone())
            } else {
                candidates[0].clone()
            }
        }
    };

    (branch, config_path)
}

fn link_setup() -> Result<()> {
    let creds = ensure_login()?;
    let mut client = CloudClient::new(&creds);
    let (_slug, pid) = resolve_project_id(&mut client)?;

    // Initiate setup
    let resp = client.post(
        &format!("/v1/projects/{}/link/setup", pid),
        &serde_json::json!({}),
    )?;
    let data: serde_json::Value = resp.into_json()?;
    let install_url = data["install_url"]
        .as_str()
        .context("Missing install_url in response")?;

    println!("Opening GitHub to install the Sp00ky Cloud app...");
    println!("  {}", install_url);
    let _ = open::that(install_url);

    // Poll until linked
    println!();
    println!("Waiting for GitHub App installation...");

    let mut attempts = 0;
    let max_attempts = 120; // 6 minutes at 3s intervals

    loop {
        thread::sleep(Duration::from_secs(3));
        attempts += 1;

        if attempts > max_attempts {
            bail!("Timed out waiting for GitHub App installation. Try again with `spky link connect`.");
        }

        let resp = client.get(&format!("/v1/projects/{}/link", pid))?;
        let data: serde_json::Value = resp.into_json()?;
        let status = data["status"].as_str().unwrap_or("");

        match status {
            "linked" => {
                let repo_owner = data["repo_owner"].as_str().unwrap_or("").to_string();
                let repo_name = data["repo_name"].as_str().unwrap_or("").to_string();

                // Repo was auto-linked with defaults — apply the detected branch
                // and manifest path.
                let (branch, config_path) = autodetect_link_settings();
                client.patch(
                    &format!("/v1/projects/{}/link", pid),
                    &serde_json::json!({ "branch": branch, "config_path": config_path }),
                )?;

                println!(
                    "Linked to {}/{} (branch '{}', manifest '{}')",
                    repo_owner, repo_name, branch, config_path
                );
                println!(
                    "  Auto-deploy: {}",
                    if data["auto_deploy"].as_bool().unwrap_or(true) {
                        "enabled"
                    } else {
                        "disabled"
                    }
                );

                // Offer to deploy now
                if is_interactive() {
                    let deploy_now = crate::ui::prefer("Deploy now?", true).unwrap_or(false);

                    if deploy_now {
                        let resp = client.post(
                            &format!("/v1/projects/{}/link/trigger", pid),
                            &serde_json::json!({}),
                        )?;
                        let run: serde_json::Value = resp.into_json()?;
                        println!(
                            "Build triggered (run: {})",
                            run["run_id"].as_str().unwrap_or("?")
                        );
                        println!("  Commit: {}", run["commit_sha"].as_str().unwrap_or("?"));
                    }
                }
                return Ok(());
            }
            "pending_repo_selection" => {
                // Installation complete but multiple repos — user needs to pick one
                if let Some(repos) = data["repos"].as_array() {
                    if repos.is_empty() {
                        continue;
                    }

                    let repo_names: Vec<String> = repos
                        .iter()
                        .map(|r| r["full_name"].as_str().unwrap_or("?").to_string())
                        .collect();

                    println!();
                    let selection = inquire::Select::new("Select repository:", repo_names)
                        .prompt()
                        .context("Failed to select repository")?;

                    // Parse owner/name
                    let parts: Vec<&str> = selection.split('/').collect();
                    if parts.len() != 2 {
                        bail!("Invalid repository format");
                    }

                    let (branch, config_path) = autodetect_link_settings();
                    client.patch(
                        &format!("/v1/projects/{}/link", pid),
                        &serde_json::json!({
                            "repo_owner": parts[0],
                            "repo_name": parts[1],
                            "branch": branch,
                            "config_path": config_path,
                        }),
                    )?;

                    println!(
                        "Linked to {} (branch '{}', manifest '{}')",
                        selection, branch, config_path
                    );

                    // Offer to deploy
                    if is_interactive() {
                        let deploy_now = crate::ui::prefer("Deploy now?", true).unwrap_or(false);

                        if deploy_now {
                            let resp = client.post(
                                &format!("/v1/projects/{}/link/trigger", pid),
                                &serde_json::json!({}),
                            )?;
                            let run: serde_json::Value = resp.into_json()?;
                            println!(
                                "Build triggered (run: {})",
                                run["run_id"].as_str().unwrap_or("?")
                            );
                        }
                    }
                    return Ok(());
                }
            }
            "not_linked" => {
                // Still waiting
                if attempts % 10 == 0 {
                    print!(".");
                }
            }
            _ => {}
        }
    }
}

fn link_status() -> Result<()> {
    let creds = require_credentials()?;
    let mut client = CloudClient::new(&creds);
    let (slug, pid) = resolve_project_id(&mut client)?;

    let resp = client.get(&format!("/v1/projects/{}/link", pid))?;
    let data: serde_json::Value = resp.into_json()?;
    let status = data["status"].as_str().unwrap_or("unknown");

    match status {
        "linked" => {
            println!("Project: {}", slug);
            println!(
                "Repository: {}/{}",
                data["repo_owner"].as_str().unwrap_or("?"),
                data["repo_name"].as_str().unwrap_or("?")
            );
            println!("Branch: {}", data["branch"].as_str().unwrap_or("?"));
            println!(
                "Auto-deploy: {}",
                if data["auto_deploy"].as_bool().unwrap_or(true) {
                    "enabled"
                } else {
                    "disabled"
                }
            );

            if let Some(runs) = data["runs"].as_array() {
                if !runs.is_empty() {
                    println!();
                    println!("Recent runs:");
                    println!(
                        "  {:<10} {:<12} {:<20} {}",
                        "STATUS", "COMMIT", "TIME", "MESSAGE"
                    );
                    println!("  {}", "-".repeat(60));
                    for run in runs {
                        let sha = run["commit_sha"].as_str().unwrap_or("?");
                        let short_sha = if sha.len() > 8 { &sha[..8] } else { sha };
                        println!(
                            "  {:<10} {:<12} {:<20} {}",
                            run["status"].as_str().unwrap_or("?"),
                            short_sha,
                            run["created_at"]
                                .as_str()
                                .unwrap_or("?")
                                .get(..19)
                                .unwrap_or("?"),
                            run["commit_message"]
                                .as_str()
                                .unwrap_or("")
                                .lines()
                                .next()
                                .unwrap_or(""),
                        );
                    }
                }
            }
        }
        "not_linked" => {
            println!("Project '{}' is not linked to a GitHub repository.", slug);
            println!("Run `spky link connect` to set up automated deployments.");
        }
        _ => {
            println!("Link status: {}", status);
        }
    }

    Ok(())
}

fn link_settings(
    branch: Option<String>,
    auto_deploy: Option<bool>,
    config_path: Option<String>,
) -> Result<()> {
    let creds = require_credentials()?;
    let mut client = CloudClient::new(&creds);
    let (_slug, pid) = resolve_project_id(&mut client)?;

    // If no flags provided, use interactive prompts
    let (branch, auto_deploy, config_path) =
        if branch.is_none() && auto_deploy.is_none() && config_path.is_none() && is_interactive() {
            // Get current settings first
            let resp = client.get(&format!("/v1/projects/{}/link", pid))?;
            let data: serde_json::Value = resp.into_json()?;
            if data["status"].as_str() != Some("linked") {
                bail!("Project is not linked. Run `spky link connect` first.");
            }

            let current_branch = data["branch"].as_str().unwrap_or("main").to_string();
            let current_auto = data["auto_deploy"].as_bool().unwrap_or(true);
            let current_config = data["config_path"]
                .as_str()
                .unwrap_or("sp00ky.yml")
                .to_string();

            let new_branch = inquire::Text::new("Branch:")
                .with_default(&current_branch)
                .prompt()
                .context("Failed to read branch")?;

            let new_config = inquire::Text::new("Path to sp00ky.yml:")
                .with_default(&current_config)
                .prompt()
                .context("Failed to read manifest path")?;

            let new_auto = crate::ui::prefer("Auto-deploy on push?", current_auto)?;

            (Some(new_branch), Some(new_auto), Some(new_config))
        } else {
            (branch, auto_deploy, config_path)
        };

    let mut body = serde_json::Map::new();
    if let Some(b) = &branch {
        body.insert("branch".to_string(), serde_json::Value::String(b.clone()));
    }
    if let Some(a) = auto_deploy {
        body.insert("auto_deploy".to_string(), serde_json::Value::Bool(a));
    }
    if let Some(c) = &config_path {
        body.insert(
            "config_path".to_string(),
            serde_json::Value::String(c.clone()),
        );
    }

    client.patch(
        &format!("/v1/projects/{}/link", pid),
        &serde_json::Value::Object(body),
    )?;

    println!("Settings updated.");
    if let Some(b) = &branch {
        println!("  Branch: {}", b);
    }
    if let Some(c) = &config_path {
        println!("  Manifest: {}", c);
    }
    if let Some(a) = auto_deploy {
        println!("  Auto-deploy: {}", if a { "enabled" } else { "disabled" });
    }

    Ok(())
}

fn link_unlink() -> Result<()> {
    let creds = require_credentials()?;
    let mut client = CloudClient::new(&creds);
    let (slug, pid) = resolve_project_id(&mut client)?;

    // No `is_interactive()` guard: it made a script unlink with no confirmation
    // at all. `consent` asks a person, takes --yes, and refuses otherwise.
    if !crate::ui::consent(&format!(
        "Unlink project '{}'? This will stop automated deployments.",
        slug
    ))? {
        println!("Cancelled.");
        return Ok(());
    }

    client.delete(&format!("/v1/projects/{}/link", pid))?;
    println!("Project '{}' unlinked from GitHub.", slug);

    Ok(())
}

fn link_trigger() -> Result<()> {
    let creds = require_credentials()?;
    let mut client = CloudClient::new(&creds);
    let (slug, pid) = resolve_project_id(&mut client)?;

    let resp = client.post(
        &format!("/v1/projects/{}/link/trigger", pid),
        &serde_json::json!({}),
    )?;
    let data: serde_json::Value = resp.into_json()?;

    println!("Build triggered for '{}'", slug);
    println!("  Run ID: {}", data["run_id"].as_str().unwrap_or("?"));
    println!("  Commit: {}", data["commit_sha"].as_str().unwrap_or("?"));
    println!("  Status: {}", data["status"].as_str().unwrap_or("pending"));

    Ok(())
}

fn link_runs() -> Result<()> {
    let creds = require_credentials()?;
    let mut client = CloudClient::new(&creds);
    let (_slug, pid) = resolve_project_id(&mut client)?;

    let resp = client.get(&format!("/v1/projects/{}/link/runs", pid))?;
    let runs: Vec<serde_json::Value> = resp.into_json()?;

    if runs.is_empty() {
        println!(
            "No build runs found. Push to the linked branch or run `spky link trigger`."
        );
        return Ok(());
    }

    println!(
        "{:<10} {:<12} {:<20} {}",
        "STATUS", "COMMIT", "TIME", "MESSAGE"
    );
    println!("{}", "-".repeat(70));

    for run in &runs {
        let sha = run["commit_sha"].as_str().unwrap_or("?");
        let short_sha = if sha.len() > 8 { &sha[..8] } else { sha };
        let time = run["created_at"].as_str().unwrap_or("?");
        let short_time = time.get(..19).unwrap_or(time);
        let msg = run["commit_message"]
            .as_str()
            .unwrap_or("")
            .lines()
            .next()
            .unwrap_or("");
        let msg_truncated = if msg.len() > 40 { &msg[..37] } else { msg };

        println!(
            "{:<10} {:<12} {:<20} {}",
            run["status"].as_str().unwrap_or("?"),
            short_sha,
            short_time,
            msg_truncated,
        );
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// Environment Variables
// ---------------------------------------------------------------------------

const VAULT_DERIVED_KEY_FILE: &str = "vault-derived-key";
const VAULT_PASSPHRASE_FILE_LEGACY: &str = "vault-passphrase";

fn vault_derived_key_path() -> PathBuf {
    dirs::home_dir()
        .unwrap_or_else(|| PathBuf::from("."))
        .join(SP00KY_DIR)
        .join(VAULT_DERIVED_KEY_FILE)
}

fn vault_passphrase_path_legacy() -> PathBuf {
    dirs::home_dir()
        .unwrap_or_else(|| PathBuf::from("."))
        .join(SP00KY_DIR)
        .join(VAULT_PASSPHRASE_FILE_LEGACY)
}

fn load_cached_derived_key() -> Option<String> {
    fs::read_to_string(vault_derived_key_path())
        .ok()
        .map(|s| s.trim().to_string())
}

fn save_cached_derived_key(hex_key: &str) -> Result<()> {
    let path = vault_derived_key_path();
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::write(&path, hex_key)?;
    Ok(())
}

fn prompt_passphrase(label: &str) -> Result<String> {
    inquire::Password::new(label)
        .with_display_mode(inquire::PasswordDisplayMode::Masked)
        .without_confirmation()
        .prompt()
        .context("Failed to read passphrase")
}

fn derive_key(passphrase: &str, salt: &[u8]) -> Result<String> {
    let params = Params::new(65536, 1, 4, Some(32))
        .map_err(|e| anyhow::anyhow!("Invalid Argon2 params: {}", e))?;
    let argon2 = Argon2::new(Algorithm::Argon2id, Version::V0x13, params);
    let mut output = [0u8; 32];
    argon2
        .hash_password_into(passphrase.as_bytes(), salt, &mut output)
        .map_err(|e| anyhow::anyhow!("Argon2 derivation failed: {}", e))?;
    Ok(hex::encode(output))
}

fn generate_salt() -> String {
    let mut salt = [0u8; 16];
    rand::thread_rng().fill_bytes(&mut salt);
    hex::encode(salt)
}

fn fetch_key_params(client: &mut CloudClient) -> Result<String> {
    let resp = client.get("/v1/vault/key-params")?;
    let data: serde_json::Value = resp.into_json()?;
    let salt_hex = data["salt"]
        .as_str()
        .context("No salt in key-params response")?;
    Ok(salt_hex.to_string())
}

/// Get the vault derived key: cached file > migrate legacy > prompt + derive.
fn get_derived_key(client: &mut CloudClient) -> Result<String> {
    // 1. Check for cached derived key
    if let Some(dk) = load_cached_derived_key() {
        return Ok(dk);
    }

    // 2. Auto-migrate legacy passphrase file
    let legacy_path = vault_passphrase_path_legacy();
    if let Ok(passphrase) = fs::read_to_string(&legacy_path) {
        let passphrase = passphrase.trim().to_string();
        if !passphrase.is_empty() {
            println!("Migrating cached passphrase to derived key...");
            let salt_hex = fetch_key_params(client)?;
            let salt = hex::decode(&salt_hex).context("Invalid salt hex")?;
            let dk = derive_key(&passphrase, &salt)?;
            save_cached_derived_key(&dk)?;
            let _ = fs::remove_file(&legacy_path);
            println!("Done. Cached derived key saved to ~/.sp00ky/vault-derived-key");
            return Ok(dk);
        }
    }

    // 3. Prompt for passphrase and derive
    let pp = prompt_passphrase("Vault passphrase:")?;
    println!("Deriving key (this may take a moment)...");
    let salt_hex = fetch_key_params(client)?;
    let salt = hex::decode(&salt_hex).context("Invalid salt hex")?;
    let dk = derive_key(&pp, &salt)?;

    if is_interactive() {
        let cache = crate::ui::prefer("Cache derived key locally in ~/.sp00ky/?", true).unwrap_or(false);
        if cache {
            save_cached_derived_key(&dk)?;
        }
    }
    Ok(dk)
}

fn ensure_vault(client: &mut CloudClient) -> Result<()> {
    let resp = client.get("/v1/vault/status")?;
    let data: serde_json::Value = resp.into_json()?;
    if data["initialized"].as_bool() == Some(true) {
        return Ok(());
    }

    if !is_interactive() {
        bail!("Vault not initialized. Run `spky env unlock` first.");
    }

    println!("Your encryption vault is not set up yet.");
    println!("Choose a passphrase to protect your environment variable secrets.");
    println!();

    let passphrase = inquire::Password::new("New vault passphrase:")
        .with_display_mode(inquire::PasswordDisplayMode::Masked)
        .prompt()
        .context("Failed to read passphrase")?;

    if passphrase.is_empty() {
        bail!("Passphrase cannot be empty.");
    }

    let confirm = inquire::Password::new("Confirm passphrase:")
        .with_display_mode(inquire::PasswordDisplayMode::Masked)
        .without_confirmation()
        .prompt()
        .context("Failed to read confirmation")?;

    if passphrase != confirm {
        bail!("Passphrases do not match.");
    }

    let salt_hex = generate_salt();
    let salt = hex::decode(&salt_hex).context("Invalid salt")?;
    println!("Deriving encryption key (this may take a moment)...");
    let dk = derive_key(&passphrase, &salt)?;
    client.post(
        "/v1/vault/init",
        &serde_json::json!({ "derived_key": dk, "salt": salt_hex }),
    )?;
    println!("Vault initialized.");

    let cache = crate::ui::prefer("Cache derived key locally in ~/.sp00ky/?", true).unwrap_or(false);
    if cache {
        save_cached_derived_key(&dk)?;
    }

    Ok(())
}

fn env_init() -> Result<()> {
    let creds = ensure_login()?;
    let mut client = CloudClient::new(&creds);

    let resp = client.get("/v1/vault/status")?;
    let data: serde_json::Value = resp.into_json()?;
    if data["initialized"].as_bool() == Some(true) {
        println!("Vault is already initialized.");
        return Ok(());
    }

    println!("Choose a passphrase to protect your environment variable secrets.");
    println!("This is separate from your GitHub login.");
    println!();

    let passphrase = inquire::Password::new("New vault passphrase:")
        .with_display_mode(inquire::PasswordDisplayMode::Masked)
        .prompt()
        .context("Failed to read passphrase")?;

    if passphrase.is_empty() {
        bail!("Passphrase cannot be empty.");
    }

    let confirm = inquire::Password::new("Confirm passphrase:")
        .with_display_mode(inquire::PasswordDisplayMode::Masked)
        .without_confirmation()
        .prompt()
        .context("Failed to read confirmation")?;

    if passphrase != confirm {
        bail!("Passphrases do not match.");
    }

    let salt_hex = generate_salt();
    let salt = hex::decode(&salt_hex).context("Invalid salt")?;
    println!("Deriving encryption key (this may take a moment)...");
    let dk = derive_key(&passphrase, &salt)?;
    client.post(
        "/v1/vault/init",
        &serde_json::json!({ "derived_key": dk, "salt": salt_hex }),
    )?;
    println!("Vault initialized successfully.");

    let cache = crate::ui::prefer("Cache derived key locally in ~/.sp00ky/?", true).unwrap_or(false);
    if cache {
        save_cached_derived_key(&dk)?;
        println!("Derived key cached at ~/.sp00ky/vault-derived-key");
    }

    Ok(())
}

fn env_set(
    name_arg: Option<String>,
    file: Option<String>,
    dev_only: bool,
    prod_only: bool,
) -> Result<()> {
    let creds = ensure_login()?;
    let mut client = CloudClient::new(&creds);

    ensure_vault(&mut client)?;

    let (slug, project) = ensure_project(&mut client)?;
    let pid = project_id(&project);

    let name = match name_arg {
        Some(n) => n.to_uppercase(),
        None => {
            if file.is_some() {
                bail!("Provide the variable name with --file, e.g. `spky cloud env set JWT_PRIVATE_KEY --file key.pem`.");
            }
            inquire::Text::new("Variable name:")
                .with_help_message("e.g. DATABASE_URL, STRIPE_KEY")
                .prompt()
                .context("Failed to read variable name")?
                .to_uppercase()
        }
    };

    if name.is_empty() {
        bail!("Variable name cannot be empty.");
    }

    // --file: read the value from a file (multi-line safe, no prompt). Target
    // environment is chosen by --dev / --prod (default: both with the same value).
    if let Some(path) = file {
        let raw = std::fs::read_to_string(&path)
            .with_context(|| format!("Could not read value file: {}", path))?;
        let val = raw.trim_end_matches(['\n', '\r']).to_string();
        if val.is_empty() {
            bail!("Value file {} is empty.", path);
        }
        let (dev_value, prod_value, both) = match (dev_only, prod_only) {
            (true, false) => (Some(val), None, false),
            (false, true) => (None, Some(val), false),
            _ => (Some(val), None, true), // both flags, or neither → both, same value
        };
        let mut body = serde_json::json!({ "both": both });
        if let Some(ref v) = dev_value {
            body["dev_value"] = serde_json::Value::String(v.clone());
        }
        if let Some(ref v) = prod_value {
            body["prod_value"] = serde_json::Value::String(v.clone());
        }
        client.put(&format!("/v1/projects/{}/envs/{}", pid, name), &body)?;
        let scope = if both {
            "development + production"
        } else if dev_only {
            "development"
        } else {
            "production"
        };
        println!(
            "Set {} ({}) for project '{}' from {}.",
            name, scope, slug, path
        );
        return Ok(());
    }

    // Ask which environments
    let env_choice = inquire::Select::new(
        "Which environment(s)?",
        vec![
            "Both (same value)",
            "Development only",
            "Production only",
            "Both (different values)",
        ],
    )
    .prompt()
    .context("Failed to read environment choice")?;

    let (dev_value, prod_value, both) = match env_choice {
        "Both (same value)" => {
            let val = inquire::Password::new(&format!("Value for {}:", name))
                .with_display_mode(inquire::PasswordDisplayMode::Masked)
                .without_confirmation()
                .prompt()
                .context("Failed to read value")?;
            (Some(val), None, true)
        }
        "Development only" => {
            let val = inquire::Password::new(&format!("Development value for {}:", name))
                .with_display_mode(inquire::PasswordDisplayMode::Masked)
                .without_confirmation()
                .prompt()
                .context("Failed to read value")?;
            (Some(val), None, false)
        }
        "Production only" => {
            let val = inquire::Password::new(&format!("Production value for {}:", name))
                .with_display_mode(inquire::PasswordDisplayMode::Masked)
                .without_confirmation()
                .prompt()
                .context("Failed to read value")?;
            (None, Some(val), false)
        }
        "Both (different values)" => {
            let dev = inquire::Password::new(&format!("Development value for {}:", name))
                .with_display_mode(inquire::PasswordDisplayMode::Masked)
                .without_confirmation()
                .prompt()
                .context("Failed to read dev value")?;
            let prod = inquire::Password::new(&format!("Production value for {}:", name))
                .with_display_mode(inquire::PasswordDisplayMode::Masked)
                .without_confirmation()
                .prompt()
                .context("Failed to read prod value")?;
            (Some(dev), Some(prod), false)
        }
        _ => unreachable!(),
    };

    let mut body = serde_json::json!({ "both": both });
    if let Some(ref v) = dev_value {
        body["dev_value"] = serde_json::Value::String(v.clone());
    }
    if let Some(ref v) = prod_value {
        body["prod_value"] = serde_json::Value::String(v.clone());
    }

    client.put(&format!("/v1/projects/{}/envs/{}", pid, name), &body)?;
    println!("Set {} for project '{}'.", name, slug);

    Ok(())
}

fn parse_env_file(path: &str) -> Result<Vec<(String, String)>> {
    let content = std::fs::read_to_string(path)
        .with_context(|| format!("Could not read env file: {}", path))?;
    let pairs: Vec<(String, String)> = content
        .lines()
        .filter(|l| {
            let trimmed = l.trim();
            !trimmed.is_empty() && !trimmed.starts_with('#')
        })
        .filter_map(|l| {
            let (key, value) = l.split_once('=')?;
            let key = key.trim().to_string();
            let mut value = value.trim().to_string();
            // Strip surrounding quotes
            if (value.starts_with('"') && value.ends_with('"'))
                || (value.starts_with('\'') && value.ends_with('\''))
            {
                value = value[1..value.len() - 1].to_string();
            }
            Some((key, value))
        })
        .collect();
    Ok(pairs)
}

fn env_import(file: String) -> Result<()> {
    let pairs = parse_env_file(&file)?;
    if pairs.is_empty() {
        bail!("No KEY=VALUE pairs found in '{}'.", file);
    }

    println!("Found {} variable(s) in '{}':", pairs.len(), file);
    for (key, _) in &pairs {
        println!("  {}", key);
    }
    println!();

    let creds = ensure_login()?;
    let mut client = CloudClient::new(&creds);
    ensure_vault(&mut client)?;
    let (slug, project) = ensure_project(&mut client)?;
    let pid = project_id(&project);

    let env_choice = inquire::Select::new(
        "Import these variables to which environment(s)?",
        vec!["Both (same value)", "Development only", "Production only"],
    )
    .prompt()
    .context("Failed to read environment choice")?;

    let confirm = crate::ui::consent(&format!(
        "Import {} variables to project '{}'?",
        pairs.len(),
        slug
    ))?;

    if !confirm {
        println!("Import cancelled.");
        return Ok(());
    }

    let total = pairs.len();
    let mut success = 0;
    let mut failed = 0;

    for (i, (key, value)) in pairs.iter().enumerate() {
        let name = key.to_uppercase();
        let body = match env_choice {
            "Both (same value)" => {
                serde_json::json!({ "both": true, "dev_value": value })
            }
            "Development only" => {
                serde_json::json!({ "both": false, "dev_value": value })
            }
            "Production only" => {
                serde_json::json!({ "both": false, "prod_value": value })
            }
            _ => unreachable!(),
        };

        print!("[{}/{}] Setting {}... ", i + 1, total, name);
        match client.put(&format!("/v1/projects/{}/envs/{}", pid, name), &body) {
            Ok(_) => {
                println!("ok");
                success += 1;
            }
            Err(e) => {
                println!("FAILED: {}", e);
                failed += 1;
            }
        }
    }

    println!();
    println!("Import complete: {} succeeded, {} failed.", success, failed);
    if failed > 0 {
        bail!("{} variable(s) failed to import.", failed);
    }

    Ok(())
}

fn env_list() -> Result<()> {
    let creds = ensure_login()?;
    let mut client = CloudClient::new(&creds);
    let (_slug, project) = ensure_project(&mut client)?;
    let pid = project_id(&project);

    let resp = client.get(&format!("/v1/projects/{}/envs", pid))?;
    let data: Vec<serde_json::Value> = resp.into_json()?;

    if data.is_empty() {
        println!("No environment variables set. Use `spky env set` to add one.");
        return Ok(());
    }

    println!("{:<30} {:<6} {:<6} {}", "NAME", "DEV", "PROD", "UPDATED");
    println!("{}", "-".repeat(65));
    for var in &data {
        let dev = if var["has_dev"].as_bool() == Some(true) {
            "yes"
        } else {
            "-"
        };
        let prod = if var["has_prod"].as_bool() == Some(true) {
            "yes"
        } else {
            "-"
        };
        let updated = var["updated_at"].as_str().unwrap_or("-");
        let short_time = updated.get(..19).unwrap_or(updated);
        println!(
            "{:<30} {:<6} {:<6} {}",
            var["name"].as_str().unwrap_or("-"),
            dev,
            prod,
            short_time,
        );
    }

    Ok(())
}

fn env_load(prod: bool) -> Result<()> {
    let creds = ensure_login()?;
    let mut client = CloudClient::new(&creds);
    let (_slug, project) = ensure_project(&mut client)?;
    let pid = project_id(&project);

    let derived_key = get_derived_key(&mut client)?;
    let environment = if prod { "production" } else { "development" };

    let resp = client.post(
        &format!("/v1/projects/{}/envs/load", pid),
        &serde_json::json!({
            "derived_key": derived_key,
            "environment": environment,
        }),
    )?;
    let data: serde_json::Value = resp.into_json()?;

    if let Some(vars) = data["variables"].as_object() {
        if vars.is_empty() {
            eprintln!("No {} variables found.", environment);
            return Ok(());
        }
        for (key, value) in vars {
            if let Some(val) = value.as_str() {
                println!("{}={}", key, val);
            }
        }
    }

    Ok(())
}

fn env_delete(name: String) -> Result<()> {
    let creds = ensure_login()?;
    let mut client = CloudClient::new(&creds);
    let (slug, project) = ensure_project(&mut client)?;
    let pid = project_id(&project);

    client.delete(&format!(
        "/v1/projects/{}/envs/{}",
        pid,
        name.to_uppercase()
    ))?;
    println!("Deleted {} from project '{}'.", name.to_uppercase(), slug);

    Ok(())
}

// env_ci_access manages CI/CD vault access: it lets `git push` deploys read
// production secrets from the vault. Enabling unwraps the vault key with the
// passphrase and hands the server a transit-encrypted copy for the build
// pipeline (the server can't otherwise decrypt the end-to-end-encrypted vault).
fn env_ci_access(disable: bool, status: bool) -> Result<()> {
    let creds = ensure_login()?;
    let mut client = CloudClient::new(&creds);

    if status {
        let resp = client.get("/v1/vault/ci-access")?;
        let data: serde_json::Value = resp.into_json()?;
        if data["enabled"].as_bool() == Some(true) {
            println!("CI/CD vault access is ENABLED — push deploys can read production secrets.");
        } else {
            println!(
                "CI/CD vault access is DISABLED. Enable it with `spky env share-ci`."
            );
        }
        return Ok(());
    }

    if disable {
        client.delete("/v1/vault/ci-access")?;
        println!("CI/CD vault access disabled. Push deploys will no longer inject vault secrets.");
        return Ok(());
    }

    // Enable: derive the key from the passphrase, then grant the server a
    // transit-encrypted copy of the vault key for the build pipeline.
    let derived_key = get_derived_key(&mut client)?;
    client.post(
        "/v1/vault/ci-access",
        &serde_json::json!({ "derived_key": derived_key }),
    )?;
    println!("CI/CD vault access enabled. Push deploys will now inject production secrets from the vault.");
    println!("Reference them in sp00ky.yml, e.g. `env: {{ cloud: {{ vault: [KEY1, KEY2] }} }}`.");

    Ok(())
}

fn env_change_passphrase() -> Result<()> {
    let creds = ensure_login()?;
    let mut client = CloudClient::new(&creds);

    let current = prompt_passphrase("Current passphrase:")?;
    let salt_hex = fetch_key_params(&mut client)?;
    let current_dk = derive_key(&current, &hex::decode(&salt_hex)?)?;

    let new_pp = inquire::Password::new("New passphrase:")
        .with_display_mode(inquire::PasswordDisplayMode::Masked)
        .prompt()
        .context("Failed to read new passphrase")?;

    if new_pp.is_empty() {
        bail!("Passphrase cannot be empty.");
    }

    let confirm = inquire::Password::new("Confirm new passphrase:")
        .with_display_mode(inquire::PasswordDisplayMode::Masked)
        .without_confirmation()
        .prompt()
        .context("Failed to read confirmation")?;

    if new_pp != confirm {
        bail!("Passphrases do not match.");
    }

    let new_salt_hex = generate_salt();
    let new_dk = derive_key(&new_pp, &hex::decode(&new_salt_hex)?)?;

    client.post(
        "/v1/vault/change-passphrase",
        &serde_json::json!({
            "current_derived_key": current_dk,
            "new_derived_key": new_dk,
            "new_salt": new_salt_hex,
        }),
    )?;

    // Update cached derived key
    if vault_derived_key_path().exists() {
        save_cached_derived_key(&new_dk)?;
        println!("Passphrase changed. Local cache updated.");
    } else {
        println!("Passphrase changed.");
    }

    Ok(())
}

#[cfg(test)]
mod manifest_tests {
    use super::*;

    fn manifest(run_on: &str) -> serde_json::Value {
        let app: backend::AppConfig = serde_yaml::from_str(&format!(
            "type: backend\n{run_on}deploy: {{ port: 8080, healthcheck: /health, expose: true }}\n"
        ))
        .unwrap();
        let deploy = app.deploy.clone().unwrap();
        build_backend_manifest("api", "slug", &None, 8080, &deploy, &[], &None, &None, &app)
    }

    /// The control plane reads `run_on` to place the backend: a pool keeps it
    /// off the core host, a machine puts a forwarder there. Absent otherwise.
    #[test]
    fn run_on_reaches_the_control_plane_in_its_two_shapes() {
        assert_eq!(
            manifest("runOn: { machine: box }\n")["run_on"],
            serde_json::json!({ "machine": "box" })
        );
        assert_eq!(
            manifest("runOn: { pool: render }\n")["run_on"],
            serde_json::json!({ "pool": "render" })
        );
        let plain = manifest("");
        assert!(plain.get("run_on").is_none(), "{plain}");
        assert_eq!(plain["expose"], true);
        assert_eq!(plain["healthcheck"], "/health");
    }
}

#[cfg(test)]
mod app_release_tests {
    use super::*;

    fn frontend_app(yaml: &str) -> backend::AppConfig {
        serde_yaml::from_str(yaml).expect("valid app config yaml")
    }

    #[test]
    fn version_read_from_deploy_context_package_json() {
        let dir = tempfile::tempdir().unwrap();
        let app_dir = dir.path().join("webapp");
        std::fs::create_dir_all(&app_dir).unwrap();
        std::fs::write(app_dir.join("package.json"), r#"{"version":"1.2.3"}"#).unwrap();
        let app = frontend_app("type: frontend\ndeploy:\n  context: ./webapp\n");
        assert_eq!(
            frontend_package_version(dir.path(), &app),
            Some("1.2.3".to_string())
        );
    }

    #[test]
    fn version_falls_back_to_dev_workdir() {
        let dir = tempfile::tempdir().unwrap();
        let app_dir = dir.path().join("devapp");
        std::fs::create_dir_all(&app_dir).unwrap();
        std::fs::write(app_dir.join("package.json"), r#"{"version":"0.9.0"}"#).unwrap();
        let app =
            frontend_app("type: frontend\ndev:\n  type: npm\n  script: dev\n  workdir: ./devapp\n");
        assert_eq!(
            frontend_package_version(dir.path(), &app),
            Some("0.9.0".to_string())
        );
    }

    #[test]
    fn missing_or_unversioned_package_json_is_none() {
        let dir = tempfile::tempdir().unwrap();
        let app = frontend_app("type: frontend\ndeploy:\n  context: ./nope\n");
        assert_eq!(frontend_package_version(dir.path(), &app), None);
        let app_dir = dir.path().join("empty");
        std::fs::create_dir_all(&app_dir).unwrap();
        std::fs::write(app_dir.join("package.json"), r#"{"name":"x"}"#).unwrap();
        let app = frontend_app("type: frontend\ndeploy:\n  context: ./empty\n");
        assert_eq!(frontend_package_version(dir.path(), &app), None);
    }
}

#[cfg(test)]
mod secret_value_tests {
    use super::*;

    #[test]
    fn literal_resolves_to_itself() {
        let vault = std::collections::HashMap::new();
        let v = backend::SecretValue::Literal("hunter2".to_string());
        assert_eq!(resolve_secret_value(&v, &vault).unwrap(), "hunter2");
    }

    #[test]
    fn vault_reference_resolves_from_map() {
        let mut vault = std::collections::HashMap::new();
        vault.insert("DB_PASSWORD".to_string(), "s3cr3t".to_string());
        let v = backend::SecretValue::Vault {
            vault: "DB_PASSWORD".to_string(),
        };
        assert_eq!(resolve_secret_value(&v, &vault).unwrap(), "s3cr3t");
    }

    #[test]
    fn missing_vault_key_errors() {
        let vault = std::collections::HashMap::new();
        let v = backend::SecretValue::Vault {
            vault: "MISSING".to_string(),
        };
        let err = resolve_secret_value(&v, &vault).unwrap_err();
        assert!(err.to_string().contains("MISSING"));
    }
}

#[cfg(test)]
mod logs_tests {
    use super::*;

    #[test]
    fn parse_json_log_entry() {
        let data = r#"{"service":"ssp","timestamp":"2026-04-22T10:23:45Z","message":"hello"}"#;
        let entry = parse_log_line(data).expect("should parse");
        assert_eq!(entry.service, "ssp");
        assert_eq!(entry.message, "hello");
        assert!(entry.ts().is_some());
    }

    #[test]
    fn parse_json_log_entry_unix_seconds() {
        let data = r#"{"service":"ssp","timestamp":1745324625,"message":"hi"}"#;
        let entry = parse_log_line(data).expect("should parse");
        assert!(entry.ts().is_some(), "numeric timestamp should decode");
    }

    #[test]
    fn parse_json_log_entry_unix_millis() {
        let data = r#"{"service":"ssp","timestamp":1745324625000,"message":"hi"}"#;
        let entry = parse_log_line(data).expect("should parse");
        // Large integer → treated as milliseconds.
        assert!(entry.ts().is_some(), "millisecond timestamp should decode");
    }

    #[test]
    fn parse_json_log_entry_missing_timestamp_is_none() {
        let data = r#"{"service":"ssp","message":"hi"}"#;
        let entry = parse_log_line(data).expect("should parse");
        assert!(entry.ts().is_none());
    }

    #[test]
    fn parse_json_log_entry_strips_ansi_from_message() {
        let data = r#"{"service":"ssp","timestamp":"2026-04-22T10:23:45Z","message":"\u001b[31mred\u001b[0m"}"#;
        let entry = parse_log_line(data).expect("should parse");
        assert_eq!(entry.message, "red");
    }

    #[test]
    fn parse_legacy_plain_text_line() {
        let entry = parse_log_line("[scheduler] booting").expect("should parse");
        assert_eq!(entry.service, "scheduler");
        assert_eq!(entry.message, "booting");
        assert!(entry.ts().is_none());
    }

    #[test]
    fn parse_unknown_service_falls_through() {
        let entry = parse_log_line("raw line with no prefix").expect("should parse");
        assert_eq!(entry.service, "unknown");
        assert_eq!(entry.message, "raw line with no prefix");
    }

    #[test]
    fn parse_empty_returns_none() {
        assert!(parse_log_line("").is_none());
        assert!(parse_log_line("   ").is_none());
    }

    #[test]
    fn parse_drops_stream_sentinels() {
        // These are SSE control markers some server implementations emit —
        // they should not surface as "unknown" log entries in the UI.
        assert!(parse_log_line("done").is_none());
        assert!(parse_log_line("Done").is_none());
        assert!(parse_log_line("[done]").is_none());
        assert!(parse_log_line("close").is_none());
        assert!(parse_log_line("eof").is_none());
        assert!(parse_log_line("  end  ").is_none());
    }

    #[test]
    fn parse_time_anchor_accepts_duration() {
        let before = chrono::Utc::now();
        let two_hours_ago = parse_time_anchor("2h").unwrap();
        let after = chrono::Utc::now();
        assert!(
            two_hours_ago <= before - chrono::Duration::hours(2) + chrono::Duration::seconds(1)
        );
        assert!(two_hours_ago >= after - chrono::Duration::hours(2) - chrono::Duration::seconds(1));
    }

    #[test]
    fn parse_time_anchor_accepts_rfc3339() {
        let ts = parse_time_anchor("2026-04-21T10:00:00Z").unwrap();
        assert_eq!(ts.to_rfc3339(), "2026-04-21T10:00:00+00:00");
    }

    #[test]
    fn parse_time_anchor_rejects_garbage() {
        assert!(parse_time_anchor("not-a-date").is_err());
    }

    #[test]
    fn parse_time_anchor_accepts_now_literal() {
        let before = chrono::Utc::now();
        let now = parse_time_anchor("now").unwrap();
        let after = chrono::Utc::now();
        assert!(now >= before && now <= after);
        // Case-insensitive + whitespace-tolerant.
        assert!(parse_time_anchor("NOW").is_ok());
        assert!(parse_time_anchor("  Now ").is_ok());
    }

    #[test]
    fn urlencode_preserves_safe_chars() {
        assert_eq!(urlencode("abcXYZ-_.~0123"), "abcXYZ-_.~0123");
    }

    #[test]
    fn urlencode_escapes_regex_metacharacters() {
        assert_eq!(urlencode("a+b&c d/e"), "a%2Bb%26c%20d%2Fe");
    }
}

#[cfg(test)]
mod fn_endpoint_tests {
    use super::*;
    use crate::backend::DeployMode;
    use serde_json::json;

    fn vms(role_ips: &[(&str, &str)]) -> serde_json::Value {
        json!({
            "vms": role_ips
                .iter()
                .map(|(r, ip)| json!({ "role": r, "internal_ip": ip }))
                .collect::<Vec<_>>()
        })
    }

    // The whole point of the fix: a Docker deployment must NEVER bake a raw
    // ephemeral container IP — it has to be the stable DNS alias.
    #[test]
    fn docker_cluster_uses_scheduler_alias_never_ip() {
        let status = vms(&[("scheduler", "172.21.0.3"), ("surrealdb", "172.21.0.2")]);
        let ep = derive_fn_endpoint(&DeployMode::Cluster, &status).unwrap();
        assert_eq!(ep, "http://scheduler:9667");
        assert!(
            !ep.contains("172."),
            "must not bake a Docker bridge IP: {ep}"
        );
    }

    #[test]
    fn docker_singlenode_uses_ssp_alias() {
        // Singlenode has no scheduler; only surrealdb + ssp on a Docker subnet.
        let status = vms(&[("surrealdb", "172.21.0.2"), ("ssp", "172.21.0.4")]);
        let ep = derive_fn_endpoint(&DeployMode::Singlenode, &status).unwrap();
        assert_eq!(ep, "http://ssp-0:8667");
        assert!(!ep.contains("172."));
    }

    #[test]
    fn firecracker_cluster_keeps_stable_scheduler_ip() {
        let status = vms(&[("scheduler", "10.100.5.20"), ("surrealdb", "10.100.5.10")]);
        let ep = derive_fn_endpoint(&DeployMode::Cluster, &status).unwrap();
        assert_eq!(ep, "http://10.100.5.20:9667");
    }

    #[test]
    fn firecracker_cluster_derives_dot20_when_scheduler_ip_missing() {
        // On a redeploy the scheduler may not be listed yet; derive .20 from the
        // surrealdb subnet rather than guessing an ephemeral address.
        let status = vms(&[("surrealdb", "10.100.7.10")]);
        let ep = derive_fn_endpoint(&DeployMode::Cluster, &status).unwrap();
        assert_eq!(ep, "http://10.100.7.20:9667");
    }

    #[test]
    fn firecracker_singlenode_uses_ssp_port() {
        let status = vms(&[("surrealdb", "10.100.9.10")]);
        let ep = derive_fn_endpoint(&DeployMode::Singlenode, &status).unwrap();
        assert_eq!(ep, "http://10.100.9.10:8667");
    }

    #[test]
    fn prefers_canonical_endpoint_when_host_is_stable() {
        let mut status = vms(&[("scheduler", "172.21.0.3")]);
        status["fn_endpoint"] = json!("http://scheduler:9667");
        assert_eq!(
            derive_fn_endpoint(&DeployMode::Cluster, &status).unwrap(),
            "http://scheduler:9667"
        );
    }

    #[test]
    fn rejects_canonical_endpoint_that_is_a_raw_docker_ip() {
        // An older control plane might still hand us a raw IP — ignore it and
        // derive the alias so the stale-IP bug can't be reintroduced.
        let mut status = vms(&[("scheduler", "172.21.0.3")]);
        status["scheduler_url"] = json!("http://172.21.0.3:9667");
        let ep = derive_fn_endpoint(&DeployMode::Cluster, &status).unwrap();
        assert_eq!(ep, "http://scheduler:9667");
        assert!(!ep.contains("172."));
    }

    #[test]
    fn no_vms_yields_none() {
        assert!(derive_fn_endpoint(&DeployMode::Cluster, &json!({ "vms": [] })).is_none());
        assert!(derive_fn_endpoint(&DeployMode::Cluster, &json!({})).is_none());
    }

    #[test]
    fn host_parsing_and_stability_predicate() {
        assert_eq!(endpoint_host("http://scheduler:9667"), "scheduler");
        assert_eq!(endpoint_host("http://172.21.0.3:9667/info"), "172.21.0.3");
        assert_eq!(endpoint_host("http://:9667"), "");
        assert!(is_stable_endpoint_host("scheduler"));
        assert!(is_stable_endpoint_host("10.100.5.20")); // Firecracker
        assert!(!is_stable_endpoint_host("172.21.0.3")); // Docker bridge IP
        assert!(!is_stable_endpoint_host("")); // empty host
    }
}

#[cfg(test)]
mod registry_push_tests {
    use super::*;

    #[test]
    fn registry_digest_reads_docker_push_output() {
        let digest = format!("sha256:{}", "a".repeat(64));
        let out = format!(
            "The push refers to repository [reg-abc.stg.spky.cloud/wp/api]\n\
             5f70bf18a086: Pushed\n\
             r-20260927T080000-cli: digest: {} size: 1573\n",
            digest
        );
        assert_eq!(
            registry_digest(&out, "unused", "reg-abc.stg.spky.cloud", "wp/api").as_deref(),
            Some(digest.as_str())
        );
    }

    #[test]
    fn use_registry_image_rewrites_the_manifest() {
        let mut m = serde_json::json!({"image": "wp/api", "image_hash": "sha256:old"});
        use_registry_image(&mut m, "127.0.0.1:5100/wp/api@sha256:new", "sha256:new");
        assert_eq!(m["image"], "127.0.0.1:5100/wp/api@sha256:new");
        assert_eq!(m["image_hash"], "sha256:new");
        assert_eq!(m["flat_semantics"], true);
    }
}

#[cfg(test)]
mod cloud_surreal_tests {
    use super::*;

    fn access(json: serde_json::Value) -> Result<CloudSurreal> {
        free_plan_surreal("talktobolo", &json, "pw".to_string())
    }

    /// The control plane's `surrealdb_access` for a free project on the shared
    /// DB becomes a namespace login that fixes both namespace and database.
    #[test]
    fn free_plan_access_is_a_namespace_login() {
        let cloud = access(serde_json::json!({
            "url": "https://surreal-free.stg.spky.cloud",
            "namespace": "talktobolo",
            "database": "main",
            "username": "owner",
            "level": "namespace",
        }))
        .unwrap();
        assert_eq!(cloud.url, "https://surreal-free.stg.spky.cloud");
        assert_eq!(cloud.username, "owner");
        assert_eq!(cloud.password, "pw");
        assert_eq!(cloud.auth_namespace.as_deref(), Some("talktobolo"));
        assert_eq!(
            cloud.target("main", "app"),
            ("talktobolo".to_string(), "main".to_string())
        );
    }

    #[test]
    fn free_plan_access_without_a_database_keeps_the_manifests() {
        let cloud = access(serde_json::json!({
            "url": "https://surreal-free.stg.spky.cloud",
            "namespace": "talktobolo",
            "username": "owner",
        }))
        .unwrap();
        assert_eq!(
            cloud.target("main", "app"),
            ("talktobolo".to_string(), "app".to_string())
        );
    }

    #[test]
    fn root_login_targets_the_manifest() {
        let cloud = CloudSurreal {
            url: "https://acme-db.spky.cloud".to_string(),
            username: "root".to_string(),
            password: "pw".to_string(),
            auth_namespace: None,
            database: None,
        };
        assert_eq!(
            cloud.target("acme", "app"),
            ("acme".to_string(), "app".to_string())
        );
    }

    #[test]
    fn free_plan_without_a_login_says_to_deploy() {
        for json in [
            serde_json::Value::Null,
            serde_json::json!({ "url": "https://surreal-free.stg.spky.cloud", "namespace": "talktobolo" }),
        ] {
            let err = access(json).err().expect("no login").to_string();
            assert!(err.contains("next `spky deploy`"), "{err}");
        }
    }

    #[test]
    fn free_plan_on_its_own_db_is_pointed_at_sp00ky_yml() {
        let err = access(serde_json::json!({
            "url": "wss://acme.surreal.cloud",
            "namespace": "acme",
            "database": "main",
            "external": true,
        }))
        .err()
        .expect("external DB")
        .to_string();
        assert!(
            err.contains("its own SurrealDB (wss://acme.surreal.cloud)"),
            "{err}"
        );
        assert!(err.contains("surrealdb.hosting: external"), "{err}");
    }

    #[test]
    fn unknown_login_level_is_refused() {
        let err = access(serde_json::json!({
            "url": "https://surreal-free.stg.spky.cloud",
            "namespace": "talktobolo",
            "database": "main",
            "username": "owner",
            "level": "database",
        }))
        .err()
        .expect("database-level login")
        .to_string();
        assert!(err.contains("'database'-level"), "{err}");
    }
}

#[cfg(test)]
mod worker_backend_tests {
    use super::*;
    use std::path::Path;

    fn worker(yaml: &str) -> backend::WorkerDeployConfig {
        serde_yaml::from_str(yaml).expect("worker yaml")
    }

    #[test]
    fn esbuild_args_are_pinned_and_map_text_globs_to_loaders() {
        let w = worker("entry: ./src/index.ts\ntextModules: [\"**/*.surql\", \"prompts/*.md\", \"other/*.surql\"]\n");
        let args = worker_esbuild_args(Path::new("/p/src/index.ts"), Path::new("/tmp/out.js"), &w);
        let esbuild = format!("esbuild@{}", WORKER_ESBUILD_VERSION);
        assert_eq!(
            args,
            vec![
                "--yes",
                esbuild.as_str(),
                "/p/src/index.ts",
                "--bundle",
                "--format=esm",
                "--platform=neutral",
                "--conditions=workerd,worker,browser",
                "--main-fields=module,main",
                "--external:node:*",
                "--external:cloudflare:*",
                "--external:*.wasm",
                "--metafile=/tmp/out.js.meta.json",
                "--loader:.surql=text",
                "--loader:.md=text",
                "--outfile=/tmp/out.js",
            ]
        );
        // An exact version, never a range or a tag.
        assert!(WORKER_ESBUILD_VERSION.split('.').all(|p| p.parse::<u32>().is_ok()));
    }

    /// Under `nodejs_compat` the runtime resolves bare builtins (`buffer`) as
    /// well as `node:buffer`, so both spellings stay imports in the bundle.
    #[test]
    fn nodejs_compat_keeps_bare_node_builtins_external() {
        let entry = Path::new("/p/src/index.ts");
        let out = Path::new("/tmp/out.js");
        let without = worker_esbuild_args(entry, out, &worker("entry: i.ts\n"));
        assert!(!without.iter().any(|a| a == "--external:buffer"));

        for flag in ["nodejs_compat", "nodejs_compat_v2"] {
            let w = worker(&format!(
                "entry: i.ts\ncompatibilityFlags: [{flag}]\ntextModules: [\"**/*.surql\"]\n"
            ));
            let args = worker_esbuild_args(entry, out, &w);
            let externals: Vec<&str> = args
                .iter()
                .filter_map(|a| a.strip_prefix("--external:"))
                .collect();
            assert_eq!(externals[..3], ["node:*", "cloudflare:*", "*.wasm"]);
            assert_eq!(externals[3..], *NODE_BUILTIN_MODULES);
            for m in ["assert", "async_hooks", "buffer", "crypto", "events", "fs/promises", "path",
                "process", "stream", "string_decoder", "url", "util", "zlib"]
            {
                assert!(externals.contains(&m), "{m} missing");
            }
            // Builtins sit between the fixed flags and the loaders/outfile.
            assert_eq!(args[args.len() - 2], "--loader:.surql=text");
            assert_eq!(args[args.len() - 1], "--outfile=/tmp/out.js");
        }
    }

    /// A bare wasm import resolves through node_modules, a relative one from
    /// its importer; both ship as `<hash>-<file>` modules after the bundle.
    #[test]
    fn wasm_imports_ship_as_modules_after_the_bundle() {
        use base64::Engine as _;

        let dir = tempfile::tempdir().unwrap();
        let app = dir.path().join("apps/api");
        let pkg = dir.path().join("node_modules/loro-crdt/web");
        fs::create_dir_all(app.join("src/wasm")).unwrap();
        fs::create_dir_all(&pkg).unwrap();
        fs::write(pkg.join("loro_wasm_bg.wasm"), b"\0asm-loro").unwrap();
        fs::write(app.join("src/wasm/own.wasm"), b"\0asm-own").unwrap();
        let meta = serde_json::json!({
            "inputs": {
                "src/index.ts": { "imports": [
                    { "path": "loro-crdt/web/loro_wasm_bg.wasm", "kind": "import-statement", "external": true },
                    { "path": "./wasm/own.wasm", "kind": "import-statement", "external": true },
                    { "path": "node:buffer", "kind": "import-statement", "external": true },
                    { "path": "src/other.ts", "kind": "import-statement" }
                ] },
                "src/other.ts": { "imports": [
                    { "path": "loro-crdt/web/loro_wasm_bg.wasm", "kind": "import-statement", "external": true }
                ] }
            }
        });
        let wasm = worker_wasm_imports(&meta, &app).unwrap();
        assert_eq!(wasm.len(), 2, "{wasm:?}");
        let loro = wasm.iter().find(|w| w.specifier.starts_with("loro")).unwrap();
        let own = wasm.iter().find(|w| w.specifier == "./wasm/own.wasm").unwrap();
        assert!(loro.module.ends_with("-loro_wasm_bg.wasm") && loro.module.find('-') == Some(16), "{}", loro.module);
        assert!(own.module.ends_with("-own.wasm"));

        let bundle = "import loroWasm from \"loro-crdt/web/loro_wasm_bg.wasm\";\nimport own from \"./wasm/own.wasm\";\nexport default {};\n";
        let out = String::from_utf8(append_wasm_modules(bundle, &wasm).unwrap()).unwrap();
        assert!(out.starts_with(&format!("import loroWasm from \"./{}\";\nimport own from \"./{}\";\n", loro.module, own.module)), "{out}");
        let lines: Vec<&str> = out.trim_end().lines().filter(|l| l.starts_with(WASM_MODULE_LINE)).collect();
        assert_eq!(lines.len(), 2);
        let (name, b64) = lines[0][WASM_MODULE_LINE.len()..].split_once(' ').unwrap();
        assert_eq!(name, loro.module);
        assert_eq!(base64::engine::general_purpose::STANDARD.decode(b64).unwrap(), b"\0asm-loro");
        assert!(out.ends_with('\n') && !out.contains("loro-crdt/web"));
    }

    #[test]
    fn a_missing_wasm_file_fails_the_deploy() {
        let dir = tempfile::tempdir().unwrap();
        let meta = serde_json::json!({ "inputs": { "src/index.ts": { "imports": [
            { "path": "nope/x.wasm", "kind": "import-statement", "external": true }
        ] } } });
        let err = worker_wasm_imports(&meta, dir.path()).unwrap_err().to_string();
        assert!(err.contains("\"nope/x.wasm\"") && err.contains("not found"), "{err}");
        assert!(worker_wasm_imports(&serde_json::json!({ "inputs": {} }), dir.path()).unwrap().is_empty());
    }

    #[test]
    fn unresolved_imports_fail_with_the_module_and_a_hint() {
        let stderr = "\
\u{2718} [ERROR] Could not resolve \"buffer\"

    node_modules/legacy/index.js:1:23:
      1 \u{2502} import { Buffer } from \"buffer\";

  The package \"buffer\" wasn't found on the file system but is built into node.

\u{2718} [ERROR] Could not resolve \"left-pad\"

\u{2718} [ERROR] Could not resolve \"buffer\"

3 errors
";
        assert_eq!(esbuild_unresolved_imports(stderr), vec!["buffer", "left-pad"]);

        let plain = worker("entry: i.ts\n");
        let err = worker_bundle_error("api", &plain, stderr);
        assert!(err.contains("could not resolve \"buffer\", \"left-pad\""), "{err}");
        assert!(err.contains("`node:<name>`") && err.contains("nodejs_compat"), "{err}");
        assert!(err.contains("drop the dependency"), "{err}");

        let compat = worker("entry: i.ts\ncompatibilityFlags: [nodejs_compat]\n");
        let err = worker_bundle_error("api", &compat, stderr);
        assert!(!err.contains("add `nodejs_compat`"), "{err}");

        assert_eq!(
            worker_bundle_error("api", &plain, "some other failure"),
            "Bundling Worker backend 'api' failed"
        );
    }

    #[test]
    fn app_dir_is_the_nearest_package_json_inside_the_project() {
        let dir = tempfile::TempDir::new().unwrap();
        let root = dir.path();
        std::fs::create_dir_all(root.join("apps/api/src")).unwrap();
        let entry = root.join("apps/api/src/index.ts");
        assert_eq!(worker_app_dir(&entry, root), root);
        std::fs::write(root.join("apps/api/package.json"), "{}").unwrap();
        assert_eq!(worker_app_dir(&entry, root), root.join("apps/api"));
    }

    #[test]
    fn job_config_sends_worker_backends_to_worker_urls() {
        let config: backend::Sp00kyConfig = serde_yaml::from_str(
            "\
apps:
  api:
    type: backend
    spec: a.yml
    method: { type: outbox, table: job, schema: a.surql }
    worker: { entry: i.ts }
    auth: { type: token, token: shh }
    deploy: { timeout: 120, timeoutOverridable: true }
  hosted:
    type: backend
    spec: b.yml
    baseUrl: https://hosted.example.com
    method: { type: outbox, table: job_hosted, schema: b.surql }
  nourl:
    type: backend
    spec: c.yml
    method: { type: outbox, table: job_nourl, schema: c.surql }
  local:
    type: backend
    scope: devOnly
    method: { type: outbox, table: job_local, schema: d.surql }
    worker: { entry: d.ts }
",
        )
        .unwrap();
        assert_eq!(
            cloudflare_job_config(&config),
            serde_json::json!([
                {
                    "name": "api", "base_url": "worker://api", "table": "job", "auth_token": "shh",
                    "timeout": 120, "timeout_overridable": true,
                },
                { "name": "hosted", "base_url": "https://hosted.example.com", "table": "job_hosted" },
            ])
        );
    }

    /// The field names are a contract with the control plane.
    #[test]
    fn manifest_shape() {
        let w = worker(
            "\
entry: ./src/index.ts
compatibilityFlags: [nodejs_compat]
cpuMs: 300000
ai: AI
workflows: [{ binding: INGEST, class: IngestMaterial }]
expose: [/llm/*]
",
        );
        let env = worker_backend_env(
            &["SPKY_ENV=cloud".into(), "SPKY_DB_NS=t".into()],
            &["APP_ORIGIN=https://t.example".into(), "SPKY_DB_NS=override".into(), "EQ=a=b".into()],
        );
        assert_eq!(
            build_worker_backend_manifest("api", "abc123", &w, env),
            serde_json::json!({
                "name": "api",
                "hash": "abc123",
                "compatibility_date": backend::DEFAULT_WORKER_COMPATIBILITY_DATE,
                "compatibility_flags": ["nodejs_compat"],
                "cpu_ms": 300000,
                "ai": "AI",
                "workflows": [{ "binding": "INGEST", "class": "IngestMaterial" }],
                "expose": ["/llm/*"],
                "env": {
                    "APP_ORIGIN": "https://t.example",
                    "EQ": "a=b",
                    "SPKY_DB_NS": "override",
                    "SPKY_ENV": "cloud",
                },
            })
        );

        let bare = build_worker_backend_manifest("api", "h", &worker("entry: i.ts\n"), Default::default());
        assert_eq!(bare["cpu_ms"], serde_json::Value::Null);
        assert_eq!(bare["ai"], serde_json::Value::Null);
        assert_eq!(bare["workflows"], serde_json::json!([]));
        assert_eq!(bare["expose"], serde_json::json!([]));
        assert_eq!(bare["env"], serde_json::json!({}));
    }
}

// ── spky db ─────────────────────────────────────────────────────────────────

pub fn db(action: DbCommands) -> Result<()> {
    match action {
        DbCommands::Upgrade {
            to,
            no_cutover,
            soak_minutes,
            confirm,
            no_wait,
            action,
        } => match action {
            None => db_upgrade_start(to, no_cutover, soak_minutes, confirm, no_wait),
            Some(DbUpgradeCommands::Status) => db_upgrade_status(),
            Some(DbUpgradeCommands::Watch) => db_upgrade_follow(),
            Some(DbUpgradeCommands::Cutover) => db_upgrade_ask("cutover", "Going ahead with the cutover."),
            Some(DbUpgradeCommands::Cancel) => db_upgrade_ask(
                "cancel",
                "Stopping the upgrade. Follow it with `spky db upgrade watch`.",
            ),
            Some(DbUpgradeCommands::Finish) => db_upgrade_ask("finish", "Ending the watch window."),
            Some(DbUpgradeCommands::Rollback { confirm }) => db_upgrade_rollback(confirm),
        },
    }
}

fn db_upgrade_read(client: &mut CloudClient, pid: &str) -> Result<serde_json::Value> {
    Ok(client
        .get(&format!("/v1/projects/{pid}/database/upgrade"))?
        .into_json()?)
}

/// What a state means, in words. The console shows the same steps.
fn db_upgrade_step_label(state: &str, reverse: bool) -> &'static str {
    match (state, reverse) {
        ("preflight", _) => "Checking disk and memory",
        ("backup", _) => "Taking a backup",
        ("rehearse", _) => "Rehearsing on a copy of the data",
        ("capture", _) => "Turning on change capture",
        ("clone", _) => "Copying the data",
        ("convert", false) => "Starting the new version on the copy",
        ("convert", true) => "Starting the old version again, beside the new one",
        ("rebuild", _) => "Rebuilding indexes on the copy",
        ("sync", false) => "Catching up on changes",
        ("sync", true) => "Bringing the old data up to date",
        ("verify", _) => "Comparing every row",
        ("ready", _) => "Ready for the cutover",
        ("fence", _) => "Cutover: taking the last writes across",
        ("flip_stop", _) => "Cutover: stopping the old database",
        ("flip_start", _) => "Cutover: starting the new database",
        ("reconnect", _) => "Telling the sync services",
        ("smoke", _) => "Checking it from the outside",
        ("soak", _) => "Watching the new version",
        ("finalize", _) => "Cleaning up",
        ("abort", _) => "Undoing the upgrade",
        ("revert", _) => "Bringing the old version back",
        ("rollback", _) => "Rolling back",
        ("done", _) => "Done",
        ("failed", _) => "Failed",
        ("aborted", _) => "Cancelled",
        ("rolled_back", _) => "Rolled back",
        _ => "Working",
    }
}

fn print_db_upgrade_run(run: &serde_json::Value) {
    let state = run["state"].as_str().unwrap_or("?");
    let reverse = run["reverse"].as_bool().unwrap_or(false);
    println!(
        "  Upgrade {} -> {}: {}",
        run["from_version"].as_str().unwrap_or("?"),
        run["to_version"].as_str().unwrap_or("?"),
        db_upgrade_step_label(state, reverse)
    );
    let stats = &run["stats"];
    if let Some(ms) = stats["hold_ms"].as_i64() {
        println!("  Writes refused at the cutover: {:.1} s", ms as f64 / 1000.0);
    }
    if let Some(rows) = stats["applied_rows"].as_i64() {
        println!("  Rows replayed: {rows}");
    }
    if let Some(rows) = stats["verified_rows"].as_i64() {
        println!("  Rows compared: {rows}");
    }
    if let Some(until) = run["soak_until"].as_str() {
        if state == "soak" {
            println!("  Watch window ends: {until}");
        }
    }
    if let Some(until) = run["rollback_until"].as_str() {
        println!("  Old data kept until: {until}");
    }
    if let Some(warning) = run["warning"].as_str() {
        crate::ui::warn(warning);
    }
    if let Some(error) = run["error"].as_str() {
        crate::ui::error(error);
    }
}

fn db_upgrade_status() -> Result<()> {
    let creds = require_credentials()?;
    let mut client = CloudClient::new(&creds);
    let (slug, pid) = resolve_project_id(&mut client)?;
    let status = db_upgrade_read(&mut client, &pid)?;
    println!("  {slug}: SurrealDB {}", status["current"].as_str().unwrap_or("?"));
    if status["up_to_date"].as_bool().unwrap_or(false) {
        println!("  On the newest version we offer.");
    } else if let Some(target) = status["target"].as_str() {
        let beta = if status["beta"].as_bool().unwrap_or(false) { " (beta)" } else { "" };
        println!("  Next step: {target}{beta}");
    }
    for blocker in status["blockers"].as_array().into_iter().flatten() {
        crate::ui::warn(blocker["message"].as_str().unwrap_or("Blocked."));
    }
    if status["upgrade"].is_object() {
        print_db_upgrade_run(&status["upgrade"]);
    }
    Ok(())
}

fn db_upgrade_start(
    to: Option<String>,
    no_cutover: bool,
    soak_minutes: Option<u32>,
    confirm: Option<String>,
    no_wait: bool,
) -> Result<()> {
    let creds = require_credentials()?;
    let mut client = CloudClient::new(&creds);
    let (slug, pid) = resolve_project_id(&mut client)?;
    let status = db_upgrade_read(&mut client, &pid)?;

    if status["upgrade"]["active"].as_bool().unwrap_or(false) {
        println!("  An upgrade is already running.");
        return db_upgrade_follow();
    }
    let current = status["current"].as_str().unwrap_or("?");
    if status["up_to_date"].as_bool().unwrap_or(false) {
        println!("  SurrealDB {current} is the newest version we offer.");
        return Ok(());
    }
    if let Some(blocker) = status["blockers"].as_array().and_then(|b| b.first()) {
        anyhow::bail!("{}", blocker["message"].as_str().unwrap_or("This upgrade is blocked."));
    }
    let Some(target) = status["target"].as_str() else {
        anyhow::bail!("There is no upgrade to offer for SurrealDB {current}.");
    };
    if let Some(asked) = &to {
        if asked != target {
            anyhow::bail!("The next step from {current} is {target}, not {asked}. Upgrades go one step at a time.");
        }
    }

    let one_way = status["one_way"].as_bool().unwrap_or(false);
    let soak = soak_minutes.unwrap_or(60);
    let confirmed = if one_way {
        let beta = if status["beta"].as_bool().unwrap_or(false) { ", a beta release," } else { "" };
        println!("  This moves {slug} from SurrealDB {current} to {target}{beta}.");
        println!("  - The database keeps serving while the new version catches up, then refuses");
        println!("    writes for a few seconds at the cutover. Clients retry them.");
        println!("  - Every row is compared before the cutover. Any failure before it leaves the");
        println!("    database exactly as it is.");
        println!("  - For {soak} minutes after it, `spky db upgrade cancel` goes back without losing");
        println!("    a write. After that the old data is kept 7 days, but going back drops newer writes.");
        println!("  - Apps built before JS SDK 2.1.0 or Dart canary.363 must be updated first.");
        crate::ui::consent_naming(
            &format!("Upgrade '{slug}' to {target}?"),
            &slug,
            confirm.as_deref(),
        )?
    } else {
        println!("  This moves {slug} from SurrealDB {current} to {target}.");
        println!("  - A backup first, then a rehearsal on a copy of the data.");
        println!("  - Then a few seconds of downtime while the database restarts on the new version.");
        println!("  - The old data is kept 7 days. Going back drops writes made since.");
        crate::ui::consent(&format!("Upgrade '{slug}' to {target}?"))?
    };
    if !confirmed {
        println!("Cancelled.");
        return Ok(());
    }

    let mut body = serde_json::json!({ "to": target, "no_cutover": no_cutover });
    if soak_minutes == Some(0) {
        anyhow::bail!("--soak-minutes must be at least 1. To end the watch window early: `spky db upgrade finish`.");
    }
    if let Some(minutes) = soak_minutes {
        body["soak_minutes"] = serde_json::json!(minutes);
    }
    client.post(&format!("/v1/projects/{pid}/database/upgrade"), &body)?;
    println!("  Upgrade started.");
    if no_wait {
        println!("  Follow it with `spky db upgrade watch`.");
        return Ok(());
    }
    db_upgrade_follow()
}

/// Prints each new step until the run ends or needs a person. Interrupting this
/// stops nothing: the upgrade runs in the cloud.
fn db_upgrade_follow() -> Result<()> {
    let creds = require_credentials()?;
    let mut client = CloudClient::new(&creds);
    let (_slug, pid) = resolve_project_id(&mut client)?;
    let mut last = String::new();
    let mut failures = 0;
    loop {
        let status = match db_upgrade_read(&mut client, &pid) {
            Ok(status) => {
                failures = 0;
                status
            }
            Err(e) => {
                failures += 1;
                if failures > 30 {
                    return Err(e);
                }
                std::thread::sleep(std::time::Duration::from_secs(2));
                continue;
            }
        };
        let run = &status["upgrade"];
        let Some(state) = run["state"].as_str() else {
            println!("  No upgrade has run for this project.");
            return Ok(());
        };
        let reverse = run["reverse"].as_bool().unwrap_or(false);
        let key = format!("{state}/{reverse}");
        if key != last {
            println!("  {}", db_upgrade_step_label(state, reverse));
            last = key;
        }
        match state {
            "done" | "aborted" | "rolled_back" => {
                print_db_upgrade_run(run);
                return Ok(());
            }
            "failed" => {
                print_db_upgrade_run(run);
                if run["stats"]["not_serving"].as_bool().unwrap_or(false) {
                    anyhow::bail!("The database is not serving. Run `spky restart --surreal`, and contact support if it stays down.");
                }
                anyhow::bail!("The upgrade failed and the database is unchanged.");
            }
            // A rollback or an abort asked for in the watch window hasn't begun yet:
            // keep following.
            "soak"
                if !run["rollback_requested"].as_bool().unwrap_or(false)
                    && !run["abort_requested"].as_bool().unwrap_or(false) =>
            {
                print_db_upgrade_run(run);
                println!("  The new version is live. If something looks wrong:");
                println!("    spky db upgrade cancel    goes back without losing a write");
                println!("    spky db upgrade finish    ends the watch window now");
                return Ok(());
            }
            "ready" if run["hold_at_ready"].as_bool().unwrap_or(false) => {
                print_db_upgrade_run(run);
                println!("  Waiting for the go: `spky db upgrade cutover`, or `spky db upgrade cancel`.");
                return Ok(());
            }
            _ => {}
        }
        std::thread::sleep(std::time::Duration::from_secs(2));
    }
}

fn db_upgrade_ask(what: &str, message: &str) -> Result<()> {
    let creds = require_credentials()?;
    let mut client = CloudClient::new(&creds);
    let (_slug, pid) = resolve_project_id(&mut client)?;
    client.post(
        &format!("/v1/projects/{pid}/database/upgrade/{what}"),
        &serde_json::json!({}),
    )?;
    println!("  {message}");
    Ok(())
}

fn db_upgrade_rollback(confirm: Option<String>) -> Result<()> {
    let creds = require_credentials()?;
    let mut client = CloudClient::new(&creds);
    let (slug, pid) = resolve_project_id(&mut client)?;
    let status = db_upgrade_read(&mut client, &pid)?;
    let run = &status["upgrade"];
    let flip = run["flip_at"].as_str().unwrap_or("the cutover");
    println!(
        "  This puts {slug} back on SurrealDB {} with the data as it stood at {flip}.",
        run["from_version"].as_str().unwrap_or("?")
    );
    println!("  EVERY WRITE MADE SINCE THEN IS DROPPED.");
    if run["state"].as_str() == Some("soak") {
        println!("  The watch window is still open: `spky db upgrade cancel` goes back without losing anything.");
    }
    if !crate::ui::consent_naming(
        &format!("Roll '{slug}' back and drop those writes?"),
        &slug,
        confirm.as_deref(),
    )? {
        println!("Cancelled.");
        return Ok(());
    }
    client.post(
        &format!("/v1/projects/{pid}/database/upgrade/rollback"),
        &serde_json::json!({}),
    )?;
    println!("  Rolling back.");
    db_upgrade_follow()
}

// ── spky host, spky project move ────────────────────────────────────────────

/// The reason a pro project's host and move calls refuse, as a sentence. The
/// control plane answers these with a code and a message that already says why.
fn reason_sentence(message: &str) -> String {
    let message = message.trim().trim_end_matches('.');
    let mut chars = message.chars();
    match chars.next() {
        Some(first) => format!("{}{}.", first.to_uppercase(), chars.as_str()),
        None => String::new(),
    }
}

/// One line per VM, then what an upgrade waiting on the project host means.
fn host_lines(status: &serde_json::Value) -> Vec<String> {
    let hosts = status["hosts"].as_array().cloned().unwrap_or_default();
    if hosts.is_empty() {
        return vec![if status["placement"].as_str() == Some("preparing") {
            "  This project's own VMs are being prepared.".to_string()
        } else {
            "  This project has no VMs of its own.".to_string()
        }];
    }
    let quiet = status["quiet_window"].as_str().unwrap_or("");
    let mut lines = Vec::new();
    let mut pending = false;
    for host in &hosts {
        let kind = match host["kind"].as_str().unwrap_or("?") {
            "app" => "Project host",
            "db" => "Database VM",
            other => other,
        };
        lines.push(format!(
            "  {:<14}{:<9}{:<7}{}",
            kind,
            host["server_type"].as_str().unwrap_or("?"),
            host["location"].as_str().unwrap_or("?"),
            host["status"].as_str().unwrap_or("?"),
        ));
        if !host["upgrade_pending"].as_bool().unwrap_or(false) {
            continue;
        }
        pending = true;
        let target = host["target_type"].as_str().unwrap_or("a larger type");
        match host["upgrade_state"].as_str().filter(|s| !s.is_empty()) {
            Some(state) => lines.push(format!("    Upgrading to {target}: {state}.")),
            None => {
                lines.push(format!(
                    "    Upgrade to {target} waiting. It runs by itself in the quiet window, {quiet}, or now with `spky host upgrade`."
                ));
                if !host["target_available"].as_bool().unwrap_or(true) {
                    lines.push(format!(
                        "    {target} is not available in {} right now.",
                        host["location"].as_str().unwrap_or("this location")
                    ));
                }
            }
        }
        if let Some(error) = host["upgrade_error"].as_str().filter(|s| !s.is_empty()) {
            lines.push(format!("    Last upgrade error: {error}"));
        }
    }
    if pending {
        if let Some(note) = status["note"].as_str().filter(|s| !s.is_empty()) {
            lines.push(format!("  {note}"));
        }
    }
    lines
}

pub fn host(action: crate::HostCommands) -> Result<()> {
    match action {
        crate::HostCommands::Status => host_status(),
        crate::HostCommands::Upgrade => host_upgrade(),
    }
}

fn host_read(client: &mut CloudClient, pid: &str) -> Result<serde_json::Value> {
    Ok(client.get(&format!("/v1/projects/{pid}/host"))?.into_json()?)
}

fn host_status() -> Result<()> {
    let creds = require_credentials()?;
    let mut client = CloudClient::new(&creds);
    let (slug, pid) = resolve_project_id(&mut client)?;
    let status = host_read(&mut client, &pid)?;
    println!("  {slug}");
    for line in host_lines(&status) {
        println!("{line}");
    }
    Ok(())
}

fn host_upgrade() -> Result<()> {
    let creds = require_credentials()?;
    let mut client = CloudClient::new(&creds);
    let (slug, pid) = resolve_project_id(&mut client)?;
    let status = host_read(&mut client, &pid)?;
    let app = status["hosts"]
        .as_array()
        .and_then(|hosts| hosts.iter().find(|h| h["kind"].as_str() == Some("app")))
        .cloned();
    let Some(app) = app else {
        anyhow::bail!("{slug} has no project host to upgrade. See `spky host status`.");
    };
    if !app["upgrade_pending"].as_bool().unwrap_or(false) {
        println!(
            "  The project host of {slug} is already on {}.",
            app["server_type"].as_str().unwrap_or("its target type")
        );
        return Ok(());
    }
    let from = app["server_type"].as_str().unwrap_or("?");
    let to = app["target_type"].as_str().unwrap_or("a larger type");
    println!("  This moves the project host of {slug} from {from} to {to}.");
    println!("  - Web, API and live sync are down for about two minutes while it restarts.");
    println!("  - The database VM is not touched.");
    if !crate::ui::consent(&format!("Upgrade the project host of '{slug}' to {to} now?"))? {
        println!("Cancelled.");
        return Ok(());
    }
    client.post(&format!("/v1/projects/{pid}/host/upgrade"), &serde_json::json!({}))?;
    println!("  Upgrade requested. Follow it with `spky host status`.");
    Ok(())
}

/// What a move's state means, in words.
fn move_step_label(state: &str) -> &'static str {
    match state {
        "preflight" => "Checking the project can move",
        "backup" => "Taking a backup",
        "provision" => "Creating the project host and the database VM",
        "seed" => "Copying the data while the project keeps running",
        "rehearse" => "Rehearsing on a copy of the data",
        "ready" => "Ready for the cutover",
        "stop" => "Cutover: stopping the project",
        "final_sync" => "Cutover: taking the last writes across",
        "verify" => "Cutover: comparing the data",
        "flip" => "Cutover: switching traffic to the new VMs",
        "start" => "Cutover: starting the project on the new VMs",
        "smoke" => "Checking it from the outside",
        "soak" => "Watching the new VMs",
        "done" => "Done",
        "aborting" => "Undoing the move",
        "aborted" => "Cancelled",
        "failed" => "Failed",
        "rollback_stop" => "Rolling back: stopping the project",
        "rollback_sync" => "Rolling back: taking the data back",
        "rollback_flip" => "Rolling back: switching traffic back",
        "rollback_start" => "Rolling back: starting the project on the core host",
        "rolled_back" => "Rolled back",
        _ => "Working",
    }
}

/// The facts of a move worth a line each. The error is printed apart.
fn move_lines(mv: &serde_json::Value) -> Vec<String> {
    let state = mv["state"].as_str().unwrap_or("?");
    let mut lines = vec![format!("  Move: {}", move_step_label(state))];
    let stats = &mv["stats"];
    if let (Some(app), Some(db)) = (stats["app_type"].as_str(), stats["db_type"].as_str()) {
        lines.push(format!("  Machines: project host {app}, database VM {db}"));
    }
    if let Some(ms) = stats["downtime_ms"].as_i64() {
        lines.push(format!("  Project down for: {:.1} s", ms as f64 / 1000.0));
    }
    if state == "soak" {
        if let Some(until) = mv["finalize_after"].as_str() {
            lines.push(format!("  Old data kept until: {until}"));
        }
    }
    lines
}

fn print_move(mv: &serde_json::Value) {
    for line in move_lines(mv) {
        println!("{line}");
    }
    if let Some(error) = mv["error"].as_str().filter(|s| !s.is_empty()) {
        crate::ui::error(error);
    }
}

pub fn project_move(
    no_hold: bool,
    no_wait: bool,
    action: Option<crate::MoveCommands>,
) -> Result<()> {
    use crate::MoveCommands;
    match action {
        None => move_start(no_hold, no_wait),
        Some(MoveCommands::Status) => move_status(),
        Some(MoveCommands::Watch) => move_follow(),
        Some(MoveCommands::Cutover) => move_cutover(),
        Some(MoveCommands::Abort) => move_ask(
            "abort",
            "Stopping the move. Follow it with `spky project move watch`.",
        ),
        Some(MoveCommands::Rollback) => move_rollback(),
    }
}

fn move_read(client: &mut CloudClient, pid: &str) -> Result<serde_json::Value> {
    let body: serde_json::Value = client.get(&format!("/v1/projects/{pid}/move"))?.into_json()?;
    Ok(body["move"].clone())
}

fn move_status() -> Result<()> {
    let creds = require_credentials()?;
    let mut client = CloudClient::new(&creds);
    let (slug, pid) = resolve_project_id(&mut client)?;
    let mv = move_read(&mut client, &pid)?;
    println!("  {slug}");
    if mv.is_null() {
        println!("  No move has run for this project.");
        return Ok(());
    }
    print_move(&mv);
    Ok(())
}

fn move_start(no_hold: bool, no_wait: bool) -> Result<()> {
    let creds = require_credentials()?;
    let mut client = CloudClient::new(&creds);
    let (slug, pid) = resolve_project_id(&mut client)?;
    let current = move_read(&mut client, &pid)?;
    if current["active"].as_bool().unwrap_or(false) {
        println!("  A move is already running.");
        return move_follow();
    }

    println!("  This moves {slug} onto VMs of its own: a project host and a database VM.");
    println!("  - A backup first, then the data is copied across while the project keeps running.");
    if no_hold {
        println!("  - It then cuts over by itself. The project is down for a few minutes at the cutover.");
    } else {
        println!("  - It then waits for `spky project move cutover`. The project is down for a few");
        println!("    minutes at the cutover.");
    }
    println!("  - `spky project move abort` undoes it before the cutover. After it,");
    println!("    `spky project move rollback` takes the project back to the core host.");
    if !crate::ui::consent(&format!("Move '{slug}' onto its own VMs?"))? {
        println!("Cancelled.");
        return Ok(());
    }

    let body = serde_json::json!({ "hold": !no_hold });
    client.post(&format!("/v1/projects/{pid}/move"), &body)?;
    println!("  Move started.");
    if no_wait {
        println!("  Follow it with `spky project move watch`.");
        return Ok(());
    }
    move_follow()
}

/// Prints each new step until the move ends or needs a person. Interrupting this
/// stops nothing: the move runs in the cloud.
fn move_follow() -> Result<()> {
    let creds = require_credentials()?;
    let mut client = CloudClient::new(&creds);
    let (_slug, pid) = resolve_project_id(&mut client)?;
    let mut last = String::new();
    let mut failures = 0;
    loop {
        let mv = match move_read(&mut client, &pid) {
            Ok(mv) => {
                failures = 0;
                mv
            }
            Err(e) => {
                failures += 1;
                if failures > 30 {
                    return Err(e);
                }
                std::thread::sleep(std::time::Duration::from_secs(2));
                continue;
            }
        };
        let Some(state) = mv["state"].as_str() else {
            println!("  No move has run for this project.");
            return Ok(());
        };
        if state != last {
            println!("  {}", move_step_label(state));
            last = state.to_string();
        }
        match state {
            "done" | "aborted" | "rolled_back" => {
                print_move(&mv);
                return Ok(());
            }
            "failed" => {
                print_move(&mv);
                anyhow::bail!("The move failed and the project is where it was.");
            }
            "soak" => {
                print_move(&mv);
                println!("  The project runs on its own VMs. If something looks wrong:");
                println!("    spky project move rollback    takes it back to the core host");
                return Ok(());
            }
            "ready" if mv["hold"].as_bool().unwrap_or(false) => {
                print_move(&mv);
                println!("  Waiting for the go: `spky project move cutover`, or `spky project move abort`.");
                return Ok(());
            }
            _ => {}
        }
        std::thread::sleep(std::time::Duration::from_secs(2));
    }
}

fn move_ask(what: &str, message: &str) -> Result<()> {
    let creds = require_credentials()?;
    let mut client = CloudClient::new(&creds);
    let (_slug, pid) = resolve_project_id(&mut client)?;
    client.post(&format!("/v1/projects/{pid}/move/{what}"), &serde_json::json!({}))?;
    println!("  {message}");
    Ok(())
}

fn move_cutover() -> Result<()> {
    let creds = require_credentials()?;
    let mut client = CloudClient::new(&creds);
    let (slug, pid) = resolve_project_id(&mut client)?;
    println!("  {slug} goes down for a few minutes while the last writes cross to the new VMs.");
    if !crate::ui::consent(&format!("Go ahead with the cutover of '{slug}'?"))? {
        println!("Cancelled.");
        return Ok(());
    }
    client.post(&format!("/v1/projects/{pid}/move/cutover"), &serde_json::json!({}))?;
    println!("  Going ahead with the cutover.");
    move_follow()
}

fn move_rollback() -> Result<()> {
    let creds = require_credentials()?;
    let mut client = CloudClient::new(&creds);
    let (slug, pid) = resolve_project_id(&mut client)?;
    println!("  {slug} goes down while its data travels back to the core host.");
    if !crate::ui::consent(&format!("Roll '{slug}' back to the core host?"))? {
        println!("Cancelled.");
        return Ok(());
    }
    client.post(&format!("/v1/projects/{pid}/move/rollback"), &serde_json::json!({}))?;
    println!("  Rolling back.");
    move_follow()
}

#[cfg(test)]
mod host_move_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn reasons_read_as_sentences() {
        assert_eq!(reason_sentence("a backup is running"), "A backup is running.");
        assert_eq!(reason_sentence("already done."), "Already done.");
        assert_eq!(reason_sentence(""), "");
    }

    #[test]
    fn host_lines_show_each_vm_and_a_waiting_upgrade() {
        let status = json!({
            "placement": "active",
            "hosts": [
                { "kind": "app", "status": "ready", "server_type": "cx23", "location": "fsn1",
                  "target_type": "cx33", "target_available": false, "upgrade_pending": true },
                { "kind": "db", "status": "ready", "server_type": "cax21", "location": "fsn1",
                  "target_available": true, "upgrade_pending": false },
            ],
            "quiet_window": "03:30 to 05:30 UTC",
            "note": "Restarts the project host.",
        });
        let lines = host_lines(&status);
        assert!(lines[0].starts_with("  Project host"));
        assert!(lines[0].contains("cx23") && lines[0].contains("fsn1") && lines[0].ends_with("ready"));
        assert!(lines[1].contains("Upgrade to cx33 waiting"));
        assert!(lines[1].contains("03:30 to 05:30 UTC"));
        assert!(lines[2].contains("cx33 is not available in fsn1"));
        assert!(lines[3].starts_with("  Database VM") && lines[3].contains("cax21"));
        assert_eq!(lines[4], "  Restarts the project host.");
        assert_eq!(lines.len(), 5);
    }

    #[test]
    fn host_lines_for_a_running_upgrade_and_an_error() {
        let status = json!({
            "hosts": [{ "kind": "app", "status": "ready", "server_type": "cx23", "location": "fsn1",
                        "target_type": "cx33", "target_available": true, "upgrade_pending": true,
                        "upgrade_state": "requested", "upgrade_error": "no capacity" }],
            "quiet_window": "03:30 to 05:30 UTC",
        });
        let lines = host_lines(&status);
        assert_eq!(lines[1], "    Upgrading to cx33: requested.");
        assert_eq!(lines[2], "    Last upgrade error: no capacity");
    }

    #[test]
    fn host_lines_without_vms() {
        assert_eq!(
            host_lines(&json!({ "placement": "", "hosts": [] })),
            vec!["  This project has no VMs of its own."]
        );
        assert_eq!(
            host_lines(&json!({ "placement": "preparing", "hosts": [] })),
            vec!["  This project's own VMs are being prepared."]
        );
    }

    #[test]
    fn a_current_host_has_no_upgrade_lines() {
        let status = json!({
            "hosts": [{ "kind": "app", "status": "ready", "server_type": "cx33", "location": "fsn1",
                        "target_available": true, "upgrade_pending": false }],
            "note": "never shown without a waiting upgrade",
        });
        assert_eq!(host_lines(&status).len(), 1);
    }

    #[test]
    fn every_move_state_has_a_label() {
        for state in [
            "preflight", "backup", "provision", "seed", "rehearse", "ready", "stop", "final_sync",
            "verify", "flip", "start", "smoke", "soak", "done", "aborting", "aborted", "failed",
            "rollback_stop", "rollback_sync", "rollback_flip", "rollback_start", "rolled_back",
        ] {
            assert_ne!(move_step_label(state), "Working", "{state}");
        }
        assert_eq!(move_step_label("something_new"), "Working");
    }

    #[test]
    fn move_lines_report_only_what_the_stats_hold() {
        let waiting = json!({ "state": "ready", "stats": {} });
        assert_eq!(move_lines(&waiting), vec!["  Move: Ready for the cutover"]);

        let soaking = json!({
            "state": "soak",
            "finalize_after": "2026-11-09T04:00:00Z",
            "stats": { "app_type": "cx33", "db_type": "cax21", "downtime_ms": 94500 },
        });
        assert_eq!(
            move_lines(&soaking),
            vec![
                "  Move: Watching the new VMs",
                "  Machines: project host cx33, database VM cax21",
                "  Project down for: 94.5 s",
                "  Old data kept until: 2026-11-09T04:00:00Z",
            ]
        );
    }
}

/// Retention tiers for `spky backup configure`: each keeps the newest backup of
/// its last N periods. `None` leaves the stored value alone.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
struct KeepTiers {
    hourly: Option<u32>,
    daily: Option<u32>,
    weekly: Option<u32>,
    monthly: Option<u32>,
    quarterly: Option<u32>,
    yearly: Option<u32>,
}

impl KeepTiers {
    /// Mirrors `backups.RecommendedPolicy` in the control plane: three days,
    /// five calendar weeks (four only reach 24 to 29 days back mid-week), and
    /// four quarter ends.
    const RECOMMENDED: KeepTiers = KeepTiers {
        hourly: Some(0),
        daily: Some(3),
        weekly: Some(5),
        monthly: Some(0),
        quarterly: Some(4),
        yearly: Some(0),
    };

    /// Each tier set here, else the one from `other`.
    fn or(self, other: KeepTiers) -> KeepTiers {
        KeepTiers {
            hourly: self.hourly.or(other.hourly),
            daily: self.daily.or(other.daily),
            weekly: self.weekly.or(other.weekly),
            monthly: self.monthly.or(other.monthly),
            quarterly: self.quarterly.or(other.quarterly),
            yearly: self.yearly.or(other.yearly),
        }
    }

    /// The `keep` object for POST /backups/configure, `null` when no tier is set.
    fn to_json(self) -> serde_json::Value {
        let mut m = serde_json::Map::new();
        for (name, v) in [
            ("hourly", self.hourly),
            ("daily", self.daily),
            ("weekly", self.weekly),
            ("monthly", self.monthly),
            ("quarterly", self.quarterly),
            ("yearly", self.yearly),
        ] {
            if let Some(v) = v {
                m.insert(name.into(), v.into());
            }
        }
        if m.is_empty() {
            serde_json::Value::Null
        } else {
            serde_json::Value::Object(m)
        }
    }
}

/// One line for GET /backups/config, e.g.
/// "Schedule 0 3 * * * (UTC). Keeps 3 daily, 5 weekly, 4 quarterly."
fn describe_backup_config(cfg: &serde_json::Value) -> String {
    let schedule = match (cfg["enabled"].as_bool(), cfg["schedule"].as_str()) {
        (Some(true), Some(s)) if !s.is_empty() => format!("Schedule {s} (UTC)."),
        (Some(true), _) => "Enabled, but no schedule set.".to_string(),
        _ => "Scheduled backups off.".to_string(),
    };
    let mut keeps = Vec::new();
    if let Some(n) = cfg["retention"].as_u64().filter(|n| *n > 0) {
        keeps.push(format!("the newest {n}"));
    }
    for tier in ["hourly", "daily", "weekly", "monthly", "quarterly", "yearly"] {
        if let Some(n) = cfg["keep"][tier].as_u64().filter(|n| *n > 0) {
            keeps.push(format!("{n} {tier}"));
        }
    }
    let kept = if keeps.is_empty() {
        format!("{schedule} Keeps every backup.")
    } else {
        format!("{schedule} Keeps {}.", keeps.join(", "))
    };
    let pitr = &cfg["point_in_time"];
    if !pitr["enabled"].as_bool().unwrap_or(false) {
        return kept;
    }
    let reach = match (pitr["window"]["earliest"].as_str(), pitr["window"]["latest"].as_str()) {
        (Some(from), Some(to)) => format!("restores reach any moment from {from} to {to}"),
        _ => "waiting for the first backup to replay from".to_string(),
    };
    match pitr["error"].as_str() {
        Some(err) => format!("{kept}\n  Point-in-time recovery: on, {reach}. Problem: {err}"),
        None => format!("{kept}\n  Point-in-time recovery: on, {reach}."),
    }
}

/// The moment `spky backup restore --at` names: RFC 3339, a UTC date and time
/// ("2026-11-15 13:45" or with seconds, a space or a T between), or a span
/// back from now ("90m ago", "2h ago", "1d ago").
fn parse_restore_moment(s: &str, now: chrono::DateTime<chrono::Utc>) -> Result<chrono::DateTime<chrono::Utc>> {
    let s = s.trim();
    if let Some(span) = s.strip_suffix(" ago").map(str::trim) {
        let (num, unit) = span.split_at(span.find(|c: char| !c.is_ascii_digit()).unwrap_or(span.len()));
        let n: i64 = num.parse().map_err(|_| anyhow::anyhow!("cannot read {s:?}: expected a span such as \"90m ago\""))?;
        let d = match unit.trim() {
            "s" => chrono::Duration::seconds(n),
            "m" | "min" => chrono::Duration::minutes(n),
            "h" => chrono::Duration::hours(n),
            "d" => chrono::Duration::days(n),
            other => bail!("cannot read {s:?}: unknown unit {other:?} (s, m, h or d)"),
        };
        return Ok(now - d);
    }
    if let Ok(t) = chrono::DateTime::parse_from_rfc3339(s) {
        return Ok(t.with_timezone(&chrono::Utc));
    }
    for fmt in ["%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%dT%H:%M"] {
        if let Ok(t) = chrono::NaiveDateTime::parse_from_str(s, fmt) {
            return Ok(t.and_utc());
        }
    }
    bail!("cannot read {s:?} as a moment: use RFC 3339 (2026-11-15T13:45:00Z), \"2026-11-15 13:45\" (UTC) or \"90m ago\"")
}

#[cfg(test)]
mod keep_tiers_tests {
    use super::*;

    #[test]
    fn recommended_fills_only_the_tiers_not_given() {
        let flags = KeepTiers { weekly: Some(8), ..Default::default() };
        let keep = flags.or(KeepTiers::RECOMMENDED);
        assert_eq!(keep.weekly, Some(8));
        assert_eq!(keep.daily, Some(3));
        assert_eq!(keep.quarterly, Some(4));
        assert_eq!(keep.yearly, Some(0));
    }

    #[test]
    fn unset_tiers_send_no_keep_object() {
        assert!(KeepTiers::default().to_json().is_null());
        let one = KeepTiers { daily: Some(3), ..Default::default() }.to_json();
        assert_eq!(one, serde_json::json!({ "daily": 3 }));
    }

    #[test]
    fn describes_a_tiered_config() {
        let cfg = serde_json::json!({
            "enabled": true, "schedule": "0 3 * * *", "retention": 0,
            "keep": { "hourly": 0, "daily": 3, "weekly": 5, "monthly": 0, "quarterly": 4, "yearly": 0 },
        });
        assert_eq!(
            describe_backup_config(&cfg),
            "Schedule 0 3 * * * (UTC). Keeps 3 daily, 5 weekly, 4 quarterly."
        );
        let legacy = serde_json::json!({ "enabled": true, "schedule": "0 2 * * *", "retention": 7 });
        assert_eq!(describe_backup_config(&legacy), "Schedule 0 2 * * * (UTC). Keeps the newest 7.");
    }

    #[test]
    fn describes_point_in_time_recovery() {
        let cfg = serde_json::json!({
            "enabled": true, "schedule": "0 3 * * *", "retention": 3,
            "point_in_time": { "enabled": true, "window": { "earliest": "2026-11-13T09:00:00Z", "latest": "2026-11-15T08:45:00Z" } },
        });
        assert!(describe_backup_config(&cfg)
            .ends_with("Point-in-time recovery: on, restores reach any moment from 2026-11-13T09:00:00Z to 2026-11-15T08:45:00Z."));
        let fresh = serde_json::json!({ "enabled": true, "schedule": "0 3 * * *", "point_in_time": { "enabled": true, "window": null } });
        assert!(describe_backup_config(&fresh).contains("waiting for the first backup"));
    }

    #[test]
    fn reads_restore_moments() {
        let now = chrono::DateTime::parse_from_rfc3339("2026-11-15T12:00:00Z").unwrap().with_timezone(&chrono::Utc);
        let at = |s: &str| parse_restore_moment(s, now).unwrap().to_rfc3339();
        assert_eq!(at("2026-11-15T10:30:00+01:00"), "2026-11-15T09:30:00+00:00");
        assert_eq!(at("2026-11-15 10:30"), "2026-11-15T10:30:00+00:00");
        assert_eq!(at("2026-11-15T10:30:15"), "2026-11-15T10:30:15+00:00");
        assert_eq!(at("90m ago"), "2026-11-15T10:30:00+00:00");
        assert_eq!(at("1d ago"), "2026-11-14T12:00:00+00:00");
        assert!(parse_restore_moment("yesterday", now).is_err());
        assert!(parse_restore_moment("3w ago", now).is_err());
    }
}
