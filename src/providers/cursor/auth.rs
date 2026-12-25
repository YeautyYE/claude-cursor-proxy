use anyhow::Context;
use base64::Engine;
use fs2::FileExt;
use rand::RngCore;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use std::{
    fs::{self, File, OpenOptions},
    path::PathBuf,
};

use crate::auth::{AuthStorage, KeychainFileAuthStore, SystemKeychain};
use crate::{config, paths};

pub const KEYCHAIN_SERVICE: &str = "claude-cursor-proxy.cursor";
pub const KEYCHAIN_ACCOUNT: &str = "auth";

/// Refresh when access JWT is within this window of expiry (align with Codex 5min).
const REFRESH_EXPIRY_SKEW_MS: u64 = 5 * 60_000;
const CURSOR_WEBSITE_URL: &str = "https://cursor.com";
const DESKTOP_STATE_DB_QUERY_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "camelCase")]
pub struct StoredCursorAuth {
    pub access_token: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refresh_token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_key: Option<String>,
}

/// One named Cursor login in the persistent multi-account registry.
///
/// The registry intentionally lives beside the legacy `auth.json`: that file
/// remains the active credential consumed by existing request code and by
/// older proxy binaries.  `accounts.json` is only an index of credentials that
/// can be selected with `cursor auth use` or from the TUI.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct StoredCursorAccount {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    pub auth: StoredCursorAuth,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "camelCase")]
pub struct StoredCursorAccounts {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_id: Option<String>,
    #[serde(default)]
    pub accounts: Vec<StoredCursorAccount>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CursorAuth {
    pub access_token: String,
    pub refresh_token: Option<String>,
    pub api_key: Option<String>,
    pub expires: Option<u64>,
    pub user_id: Option<String>,
    pub email: Option<String>,
    pub source: String,
}

/// Public account view used by the TUI and account-management commands.
/// Credentials are present because usage fetches need the account's bearer;
/// callers should avoid displaying or logging `auth.access_token`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CursorAccountProfile {
    pub id: String,
    pub label: Option<String>,
    pub auth: CursorAuth,
    pub active: bool,
}

/// Request-scoped Cursor credential selection.  `active` records whether the
/// selected profile is the process-wide compatibility account; inactive model
/// routes must never use the global refresh/switch helpers because that would
/// leak one model's account into concurrent requests.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CursorAuthSelection {
    pub auth: CursorAuth,
    pub account_id: Option<String>,
    pub active: bool,
}

impl CursorAccountProfile {
    pub fn email(&self) -> Option<&str> {
        self.auth.email.as_deref()
    }

    pub fn display_name(&self) -> &str {
        self.label
            .as_deref()
            .map(str::trim)
            .filter(|label| {
                !label.is_empty()
                    && self
                        .auth
                        .email
                        .as_deref()
                        .is_none_or(|email| !label.eq_ignore_ascii_case(email.trim()))
            })
            .unwrap_or(&self.id)
    }
}

fn normalize_account_label(label: Option<String>) -> Option<String> {
    label.and_then(|label| {
        let trimmed = label.trim();
        (!trimmed.is_empty()).then(|| trimmed.to_string())
    })
}

pub type DefaultCursorAuthStore = KeychainFileAuthStore<StoredCursorAuth, SystemKeychain>;

pub struct CursorTokenStore<S: AuthStorage<StoredCursorAuth>> {
    store: S,
    coordinate_account_registry: bool,
}

impl<S: AuthStorage<StoredCursorAuth>> CursorTokenStore<S> {
    pub fn new(store: S) -> Self {
        Self {
            store,
            coordinate_account_registry: false,
        }
    }

    fn with_account_registry_coordination(mut self) -> Self {
        self.coordinate_account_registry = true;
        self
    }

    fn lock_refresh_commit(&self) -> anyhow::Result<Option<File>> {
        self.coordinate_account_registry
            .then(lock_account_registry)
            .transpose()
    }

    pub fn load_auth(&self) -> anyhow::Result<Option<CursorAuth>> {
        let Some(stored) = self.store.load()? else {
            return Ok(None);
        };
        if stored.access_token.trim().is_empty() {
            return Ok(None);
        }
        let auth = enrich(stored, self.auth_path());
        self.refresh_if_needed(auth)
    }

    pub fn save_auth(&self, auth: StoredCursorAuth) -> anyhow::Result<CursorAuth> {
        if auth.access_token.trim().is_empty() {
            anyhow::bail!("Cursor auth accessToken is required");
        }
        self.store.save(auth.clone())?;
        Ok(enrich(auth, self.auth_path()))
    }

    pub fn clear_auth(&self) -> anyhow::Result<()> {
        self.store.clear()
    }

    pub fn auth_path(&self) -> String {
        self.store.path()
    }

    /// Load the raw stored credential without attempting a refresh. Account
    /// migration must preserve an expired login so a later explicit switch or
    /// refresh can still use it.
    pub fn load_stored_auth(&self) -> anyhow::Result<Option<StoredCursorAuth>> {
        self.store.load()
    }

    fn refresh_if_needed(&self, auth: CursorAuth) -> anyhow::Result<Option<CursorAuth>> {
        let has_refresh = auth
            .refresh_token
            .as_deref()
            .is_some_and(|t| !t.trim().is_empty());
        let has_api_key = auth
            .api_key
            .as_deref()
            .is_some_and(|k| !k.trim().is_empty());
        if !has_refresh && !has_api_key {
            return Ok(Some(auth));
        }
        let Some(expires) = auth.expires else {
            return Ok(Some(auth));
        };
        if expires > now_ms() + REFRESH_EXPIRY_SKEW_MS {
            return Ok(Some(auth));
        }

        // Single-flight: concurrent near-expiry loads must not race the
        // rotation (a second refresh can invalidate the first's tokens).
        let _flight = refresh_single_flight();
        // The process-wide mutex above does not coordinate separate proxy
        // processes. Hold the file lock across the re-check and refresh too,
        // so two `serve` processes cannot rotate one-shot refresh tokens
        // concurrently. Mutating account paths use the same lock but perform
        // only raw reads while holding it.
        let _registry_lock = self.lock_refresh_commit()?;
        // Re-check under the lock: another request may have refreshed, or
        // `cursor auth login` may have hot-swapped the account.
        match self.store.load()? {
            Some(current)
                if current.access_token != auth.access_token
                    || current.refresh_token != auth.refresh_token
                    || current.api_key != auth.api_key =>
            {
                return Ok(Some(enrich(current, self.auth_path())));
            }
            Some(_) => {}
            None => return Ok(None),
        }

        match refresh_or_exchange(auth.refresh_token.as_deref(), auth.api_key.as_deref()) {
            Ok(Some(refreshed)) => {
                // Account CAS and the write must share the cross-process
                // registry lock.  Otherwise a concurrent `auth use` can
                // write its selected account between these two operations,
                // after which this refresh would overwrite the hot switch
                // with the old account's rotated credential.
                if let Some(current) = self.store.load()?
                    && (current.access_token != auth.access_token
                        || current.refresh_token != auth.refresh_token
                        || current.api_key != auth.api_key)
                {
                    return Ok(Some(enrich(current, self.auth_path())));
                }
                let refresh_token = resolve_next_refresh_token(
                    &refreshed,
                    auth.refresh_token.as_deref(),
                    has_api_key,
                );
                let next = StoredCursorAuth {
                    access_token: refreshed.access_token,
                    refresh_token,
                    api_key: auth.api_key.clone(),
                };
                let saved = self.save_auth(next.clone())?;
                sync_registry_after_auth_save_locked(
                    self.auth_path().as_str(),
                    &auth.access_token,
                    &next,
                );
                Ok(Some(saved))
            }
            Ok(None) => {
                // Refresh rejected — only hard-fail if already expired.
                if expires <= now_ms() {
                    anyhow::bail!(
                        "Cursor access token expired and refresh failed. Run `claude-cursor-proxy cursor auth login`."
                    );
                }
                Ok(Some(auth))
            }
            Err(err) => {
                if expires <= now_ms() {
                    Err(err).context("Cursor token refresh failed after access token expiry")
                } else {
                    // Still usable for a short while; surface on next hard expiry.
                    Ok(Some(auth))
                }
            }
        }
    }

    /// Unconditional refresh using the stored refresh token (upstream 401
    /// recovery). `failed_access_token` is the bearer that just 401'd: when
    /// the store already holds a different token (another flight refreshed,
    /// or a hot account switch happened), that stored auth is returned
    /// without spending a rotation.
    pub fn force_refresh(
        &self,
        failed_access_token: Option<&str>,
    ) -> anyhow::Result<Option<CursorAuth>> {
        let _flight = refresh_single_flight();
        let _registry_lock = self.lock_refresh_commit()?;
        let Some(stored) = self.store.load()? else {
            return Ok(None);
        };
        if stored.access_token.trim().is_empty() {
            return Ok(None);
        }
        if let Some(failed) = failed_access_token
            && stored.access_token != failed
        {
            return Ok(Some(enrich(stored, self.auth_path())));
        }
        let auth = enrich(stored.clone(), self.auth_path());
        let has_refresh = auth
            .refresh_token
            .as_deref()
            .is_some_and(|t| !t.trim().is_empty());
        let has_api_key = auth
            .api_key
            .as_deref()
            .is_some_and(|k| !k.trim().is_empty());
        if !has_refresh && !has_api_key {
            anyhow::bail!(
                "No Cursor refresh token or API key available (env bearer tokens cannot auto-renew). Run `claude-cursor-proxy cursor auth login`."
            );
        }
        let refreshed =
            refresh_or_exchange(auth.refresh_token.as_deref(), auth.api_key.as_deref())?
                .ok_or_else(|| {
                    if has_api_key {
                        anyhow::anyhow!("Cursor API key exchange returned non-success")
                    } else {
                        anyhow::anyhow!("Cursor /auth/refresh returned non-success")
                    }
                })?;
        // Account CAS and the write share the cross-process registry lock
        // acquired above. Cursor refresh tokens are often one-shot, so the
        // lock also serializes refreshes across separate proxy processes.
        if let Some(current) = self.store.load()?
            && (current.access_token != stored.access_token
                || current.refresh_token != stored.refresh_token
                || current.api_key != stored.api_key)
        {
            return Ok(Some(enrich(current, self.auth_path())));
        }
        let refresh_token =
            resolve_next_refresh_token(&refreshed, auth.refresh_token.as_deref(), has_api_key);
        let next = StoredCursorAuth {
            access_token: refreshed.access_token,
            refresh_token,
            api_key: auth.api_key,
        };
        let saved = self.save_auth(next.clone())?;
        sync_registry_after_auth_save_locked(
            self.auth_path().as_str(),
            &stored.access_token,
            &next,
        );
        Ok(Some(saved))
    }
}

/// Process-wide refresh serialization. Held across the blocking refresh HTTP
/// call; waiters re-check the store and usually return without a second
/// rotation.
fn refresh_single_flight() -> std::sync::MutexGuard<'static, ()> {
    static REFRESH_FLIGHT: std::sync::Mutex<()> = std::sync::Mutex::new(());
    REFRESH_FLIGHT.lock().unwrap_or_else(|e| e.into_inner())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CursorLogin {
    pub login_url: String,
    pub uuid: String,
    pub verifier: String,
}

#[derive(Debug, Deserialize)]
pub struct RefreshResponse {
    #[serde(rename = "accessToken")]
    pub access_token: String,
    #[serde(rename = "refreshToken")]
    pub refresh_token: String,
}

pub fn file_store() -> CursorTokenStore<DefaultCursorAuthStore> {
    let primary = paths::provider_auth_file("cursor");
    let legacy = paths::provider_legacy_auth_file("cursor");
    CursorTokenStore::new(KeychainFileAuthStore::new(
        primary.to_string_lossy().to_string(),
        legacy.to_string_lossy().to_string(),
        KEYCHAIN_SERVICE,
        KEYCHAIN_ACCOUNT,
        use_macos_keychain(),
        SystemKeychain,
    ))
    .with_account_registry_coordination()
}

fn accounts_path() -> PathBuf {
    paths::provider_accounts_file("cursor")
}

fn accounts_lock_path() -> PathBuf {
    accounts_path()
        .parent()
        .map(|parent| parent.join("accounts.lock"))
        .unwrap_or_else(|| PathBuf::from("accounts.lock"))
}

/// Serialize account-pool mutations across proxy processes. The lock file is
/// deliberately separate from `accounts.json`; replacing the JSON atomically
/// while holding this lock keeps `auth.json` and its activeId mirror together.
fn lock_account_registry() -> anyhow::Result<File> {
    let path = accounts_lock_path();
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    #[cfg(unix)]
    let file = {
        use std::os::unix::fs::OpenOptionsExt;
        OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .mode(0o600)
            .open(&path)?
    };
    #[cfg(not(unix))]
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(&path)?;
    file.lock_exclusive()?;
    Ok(file)
}

/// Human-readable location of the multi-account registry.
pub fn cursor_accounts_location() -> String {
    accounts_path().to_string_lossy().into_owned()
}

/// Return the persistent multi-account registry path for callers that need to
/// inspect or back up the account pool without duplicating path resolution.
pub fn cursor_accounts_path() -> PathBuf {
    accounts_path()
}

/// Run a short operation while holding the account-registry lock, but only
/// when the requested persisted account still exists. Usage-cache writers use
/// this to serialize deletion and persistence: a worker that observes a
/// deleted account cannot write its late dashboard result back afterward.
pub fn with_cursor_account_present<T>(
    account_id: &str,
    operation: impl FnOnce() -> T,
) -> Option<T> {
    let account_id = account_id.trim();
    if account_id.is_empty() {
        return None;
    }
    let _registry_lock = lock_account_registry().ok()?;
    // A pre-registry install exposes its legacy `auth.json` credential as a
    // synthetic profile.  There is no account row to match yet, so allow the
    // operation while the registry file is absent.  Once `accounts.json`
    // exists, it becomes authoritative: an id missing from that file was
    // deleted and must not be recreated by a late usage worker.  The check and
    // operation stay under the same lock, making deletion and persistence
    // mutually exclusive.
    match load_stored_accounts() {
        Ok(Some(stored)) => {
            if !stored
                .accounts
                .iter()
                .any(|account| account.id == account_id)
            {
                return None;
            }
        }
        Ok(None) => {}
        Err(_) => return None,
    }
    Some(operation())
}

/// Run an operation while holding the account-registry lock only when the
/// persisted account still owns `access_token`. This closes the small window
/// between a dashboard request and its cache write: a late response from a
/// credential that has since rotated must not overwrite the newer account
/// snapshot under the same stable id.
pub fn with_cursor_account_credential_present<T>(
    account_id: &str,
    access_token: &str,
    operation: impl FnOnce() -> T,
) -> Option<T> {
    let account_id = account_id.trim();
    let access_token = access_token.trim();
    if account_id.is_empty() || access_token.is_empty() {
        return None;
    }
    let _registry_lock = lock_account_registry().ok()?;
    match load_stored_accounts() {
        Ok(Some(stored)) => {
            let account = stored
                .accounts
                .iter()
                .find(|account| account.id == account_id)?;
            if account.auth.access_token != access_token {
                return None;
            }
        }
        // A legacy install has no registry row yet. Its active auth mirror is
        // still the source of truth, so reject a response from credentials
        // that were replaced while the dashboard request was in flight.
        Ok(None) => {
            let auth = load_auth_for_registry_raw()?;
            if auth.access_token != access_token {
                return None;
            }
        }
        Err(_) => return None,
    }
    Some(operation())
}

fn load_stored_accounts() -> anyhow::Result<Option<StoredCursorAccounts>> {
    let path = accounts_path();
    let raw = match fs::read_to_string(&path) {
        Ok(raw) => raw,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => {
            return Err(anyhow::Error::from(error).context(format!(
                "Failed to read Cursor accounts file {}",
                path.display()
            )));
        }
    };
    let mut stored: StoredCursorAccounts = serde_json::from_str(&raw).map_err(|error| {
        anyhow::anyhow!(
            "Failed to parse Cursor accounts file {}: {error}",
            path.display()
        )
    })?;
    // Ignore malformed/empty entries rather than letting one interrupted
    // manual edit make all other accounts unavailable.
    stored.accounts.retain(|account| {
        !account.id.trim().is_empty() && !account.auth.access_token.trim().is_empty()
    });
    stored.accounts.sort_by(|a, b| a.id.cmp(&b.id));
    if stored
        .active_id
        .as_ref()
        .is_some_and(|active| !stored.accounts.iter().any(|item| &item.id == active))
    {
        stored.active_id = stored.accounts.first().map(|account| account.id.clone());
    }
    Ok(Some(stored))
}

fn save_stored_accounts(stored: &StoredCursorAccounts) -> anyhow::Result<()> {
    let path = accounts_path();
    crate::auth::write_atomically(&path.to_string_lossy(), stored)
}

fn stored_account_id(auth: &StoredCursorAuth) -> String {
    cursor_account_digest(&auth.access_token)
}

fn stored_account_profile(
    account: &StoredCursorAccount,
    active_id: Option<&str>,
) -> CursorAccountProfile {
    CursorAccountProfile {
        id: account.id.clone(),
        label: account.label.clone(),
        auth: enrich(
            account.auth.clone(),
            accounts_path().to_string_lossy().into_owned(),
        ),
        active: active_id == Some(account.id.as_str()),
    }
}

fn synthetic_account_profile(auth: CursorAuth, active: bool) -> CursorAccountProfile {
    CursorAccountProfile {
        id: cursor_account_digest(&auth.access_token),
        label: auth.email.clone(),
        auth,
        active,
    }
}

/// Recover the selected account when the compatibility mirror was removed or
/// was written by an older binary that did not know about `accounts.json`.
/// The regular auth store remains the preferred source, so this is only a
/// fallback for an explicitly marked account.
fn load_active_registry_auth() -> anyhow::Result<Option<CursorAuth>> {
    let store = file_store();
    // Restore the compatibility mirror under the same lock used by account
    // switches. Drop the lock before calling `load_auth`: an expired registry
    // token may trigger refresh, whose commit path takes this lock again.
    {
        let _registry_lock = lock_account_registry()?;
        let Some(stored) = load_stored_accounts()? else {
            return Ok(None);
        };
        let Some(active_id) = stored.active_id.as_deref() else {
            return Ok(None);
        };
        let Some(account) = stored
            .accounts
            .iter()
            .find(|account| account.id == active_id)
        else {
            return Ok(None);
        };
        store.save_auth(account.auth.clone())?;
    }
    // Refresh (and persist any rotated refresh token) through the normal store
    // path. A concurrent switch is protected by the refresh CAS in
    // `CursorTokenStore`.
    store.load_auth()
}

fn upsert_stored_account(stored: &mut StoredCursorAccounts, account: StoredCursorAccount) {
    if let Some(existing) = stored
        .accounts
        .iter_mut()
        .find(|item| item.id == account.id)
    {
        *existing = account;
    } else {
        stored.accounts.push(account);
    }
}

fn load_store_auth_for_registry<S>(store: &CursorTokenStore<S>) -> Option<CursorAuth>
where
    S: AuthStorage<StoredCursorAuth>,
{
    // This helper is only called before account mutations take the registry
    // lock, so allow the normal refresh path to rotate an expiring token. If
    // refresh fails, preserve the raw credential so migration/listing still
    // shows the account and its refresh token.
    store.load_auth().ok().flatten().or_else(|| {
        store
            .load_stored_auth()
            .ok()
            .flatten()
            .filter(|auth| !auth.access_token.trim().is_empty())
            .map(|auth| enrich(auth, store.auth_path()))
    })
}

fn load_auth_for_registry_sync() -> Option<CursorAuth> {
    // Deliberately bypass `load_cursor_auth`: an environment bearer shadows
    // the persistent store and must never be copied into accounts.json during
    // login/add migration. The raw fallback also preserves an expired access
    // token (and its refresh token) when the normal refresh attempt fails.
    let store = file_store();
    load_store_auth_for_registry(&store).or_else(|| {
        if !cli_keychain_fallback_enabled() {
            return None;
        }
        load_official_cli_keychain_auth()
            .ok()
            .flatten()
            .or_else(|| load_official_cli_auth_json().ok().flatten())
    })
}

/// Synchronize the legacy active credential (including refresh-token
/// rotation) into the registry before a read-modify-write operation.
fn load_auth_for_registry_raw() -> Option<CursorAuth> {
    // This variant intentionally skips refresh. It is used while
    // `accounts.lock` is held; calling `load_auth_for_registry_sync` there
    // would recurse into the same lock when an access token is near expiry.
    let store = file_store();
    store
        .load_stored_auth()
        .ok()
        .flatten()
        .filter(|auth| !auth.access_token.trim().is_empty())
        .map(|auth| enrich(auth, store.auth_path()))
        .or_else(|| {
            if !cli_keychain_fallback_enabled() {
                return None;
            }
            load_official_cli_keychain_auth()
                .ok()
                .flatten()
                .or_else(|| load_official_cli_auth_json().ok().flatten())
        })
}

/// Read only the proxy's local compatibility mirror. When `accounts.json`
/// already contains profiles, an official CLI Keychain credential is not
/// enough evidence that it belongs to that pool and must not be imported.
fn load_local_auth_for_registry_raw() -> Option<CursorAuth> {
    let store = file_store();
    store
        .load_stored_auth()
        .ok()
        .flatten()
        .filter(|auth| !auth.access_token.trim().is_empty())
        .map(|auth| enrich(auth, store.auth_path()))
}

fn sync_active_registry(stored: &mut StoredCursorAccounts, active: Option<CursorAuth>) {
    let Some(active) = active else {
        return;
    };
    if active.access_token.trim().is_empty() {
        return;
    }
    let auth = StoredCursorAuth {
        access_token: active.access_token,
        refresh_token: active.refresh_token,
        api_key: active.api_key,
    };
    let digest = stored_account_id(&auth);
    let id = stored
        .active_id
        .clone()
        .filter(|id| {
            stored
                .accounts
                .iter()
                .find(|account| &account.id == id)
                .is_some_and(|account| stored_auth_identity_matches(&account.auth, &auth))
        })
        .or_else(|| {
            stored
                .accounts
                .iter()
                .find(|account| stored_auth_identity_matches(&account.auth, &auth))
                .map(|account| account.id.clone())
        })
        .unwrap_or(digest);
    let label = stored
        .accounts
        .iter()
        .find(|account| account.id == id)
        .and_then(|account| account.label.clone())
        .or(active.email);
    upsert_stored_account(
        stored,
        StoredCursorAccount {
            id: id.clone(),
            label,
            auth,
        },
    );
    stored.active_id = Some(id);
}

fn stored_auth_identity_matches(a: &StoredCursorAuth, b: &StoredCursorAuth) -> bool {
    if cursor_account_digest(&a.access_token) == cursor_account_digest(&b.access_token) {
        return true;
    }
    // Opaque access tokens do not carry a subject. A stable refresh token is
    // still enough to recognize the same account during a migration or an
    // explicit re-login, without treating an unrelated bearer as a rotation.
    if matches!(
        (a.refresh_token.as_deref(), b.refresh_token.as_deref()),
        (Some(left), Some(right))
            if !left.trim().is_empty()
                && !right.trim().is_empty()
                && left.trim() == right.trim()
    ) {
        return true;
    }
    matches!(
        (a.api_key.as_deref(), b.api_key.as_deref()),
        (Some(left), Some(right))
            if !left.trim().is_empty()
                && !right.trim().is_empty()
                && left.trim() == right.trim()
    )
}

fn sync_registry_after_auth_save_locked(
    auth_path: &str,
    previous_access_token: &str,
    next: &StoredCursorAuth,
) {
    // CursorTokenStore is generic for unit-testability. Only the production
    // file/keychain store owns this registry; custom in-memory stores must not
    // mutate the user's account pool as a side effect of a test refresh.
    let primary = paths::provider_auth_file("cursor");
    let is_default_store = auth_path == "macOS Keychain"
        || auth_path == primary.to_string_lossy()
        || auth_path == paths::provider_legacy_auth_file("cursor").to_string_lossy();
    if !is_default_store {
        return;
    }
    let Ok(Some(mut stored)) = load_stored_accounts() else {
        return;
    };
    if sync_registry_account_credentials(&mut stored, previous_access_token, next) {
        let _ = save_stored_accounts(&stored);
    }
}

/// Update the active registry entry after a successful access/refresh-token
/// rotation. Returning whether a write is needed keeps the filesystem wrapper
/// small and makes the identity/CAS rules directly testable.
fn sync_registry_account_credentials(
    stored: &mut StoredCursorAccounts,
    previous_access_token: &str,
    next: &StoredCursorAuth,
) -> bool {
    let Some(active_id) = stored.active_id.as_deref() else {
        return false;
    };
    let previous_digest = cursor_account_digest(previous_access_token);
    // A refresh must retain the account identity. If an upstream response
    // unexpectedly contains another subject, leave the registry untouched
    // rather than attaching that credential to the old account.
    if (cursor_token_has_stable_identity(previous_access_token)
        || cursor_token_has_stable_identity(&next.access_token))
        && cursor_account_digest(&next.access_token) != previous_digest
    {
        return false;
    }
    let Some(account) = stored
        .accounts
        .iter_mut()
        .find(|account| account.id == active_id)
    else {
        return false;
    };
    if account.id != previous_digest && stored_account_id(&account.auth) != previous_digest {
        return false;
    }
    if account.auth == *next {
        return false;
    }
    account.auth = next.clone();
    true
}

fn cursor_token_has_stable_identity(token: &str) -> bool {
    let Some(claims) = parse_jwt_claims(token) else {
        return false;
    };
    ["sub", "email"].iter().any(|key| {
        claims
            .get(*key)
            .and_then(serde_json::Value::as_str)
            .is_some_and(|value| !value.trim().is_empty())
    })
}

/// List all persisted Cursor accounts.  When upgrading from a single-account
/// install, the active `auth.json` is exposed as an ephemeral profile and is
/// migrated to `accounts.json` on the next login/add/switch write.
pub fn list_cursor_accounts() -> anyhow::Result<Vec<CursorAccountProfile>> {
    let env_auth = load_env_cursor_auth()?.map(|auth| synthetic_account_profile(auth, true));
    // Hold the registry lock for the complete persistent read/sync operation.
    // Read only the current raw mirror while locked: using a pre-lock auth
    // snapshot here could resurrect an account after a concurrent logout.
    let _registry_lock = if env_auth.is_none() {
        Some(lock_account_registry()?)
    } else {
        None
    };
    let mut stored = load_stored_accounts()?;
    let active_auth = if env_auth.is_none() {
        // An explicit account pool is authoritative. Only synchronize its
        // active entry from the local compatibility mirror; importing an
        // unrelated official CLI Keychain credential here would silently add
        // a third account whenever both stores are present.
        if stored
            .as_ref()
            .is_some_and(|pool| !pool.accounts.is_empty())
        {
            load_local_auth_for_registry_raw()
        } else {
            // Include official Cursor CLI keychain/file fallback credentials
            // while migrating an install that has no account pool yet.
            load_auth_for_registry_raw()
        }
    } else {
        None
    };
    let Some(mut stored) = stored.take() else {
        return Ok(active_auth
            .map(|auth| vec![synthetic_account_profile(auth, true)])
            .or_else(|| env_auth.map(|auth| vec![auth]))
            .unwrap_or_default());
    };

    // Keep a rotated active JWT (same subject, new bearer) current in the
    // registry. The refresh path writes auth.json directly; syncing here
    // avoids restoring an expired token when the user later switches away and
    // back to this account. `sync_active_registry` also handles a
    // regular login performed by an older proxy binary.
    if env_auth.is_none() && active_auth.is_some() {
        let active = active_auth;
        let before = stored.clone();
        sync_active_registry(&mut stored, active);
        if stored != before {
            save_stored_accounts(&stored)?;
        }
    }
    let env_active = env_auth.is_some();
    let mut profiles: Vec<_> = stored
        .accounts
        .iter()
        .map(|account| {
            stored_account_profile(
                account,
                if env_active {
                    None
                } else {
                    stored.active_id.as_deref()
                },
            )
        })
        .collect();
    if let Some(env_auth) = env_auth {
        profiles.insert(0, env_auth);
    }
    profiles.sort_by_key(|profile| (!profile.active, profile.display_name().to_ascii_lowercase()));
    Ok(profiles)
}

/// Return the currently selected persisted account (or the env-backed account
/// when an environment token shadows persistent credentials).
pub fn current_cursor_account() -> anyhow::Result<Option<CursorAccountProfile>> {
    Ok(list_cursor_accounts()?
        .into_iter()
        .find(|profile| profile.active))
}

/// Load the credential selected for one model without changing the global
/// compatibility mirror.  A `cursor.modelAccounts` rule wins over the active
/// account and is resolved by stable id, label, or email.  This keeps requests
/// for different models isolated when they run concurrently.
pub fn load_cursor_auth_for_model(model: &str) -> anyhow::Result<Option<CursorAuthSelection>> {
    // Environment credentials intentionally shadow the persistent account
    // pool.  There is no account to switch or refresh in this mode.
    if let Some(auth) = load_env_cursor_auth()? {
        return Ok(Some(CursorAuthSelection {
            auth,
            account_id: None,
            active: true,
        }));
    }

    let policy = config::cursor_account_routing_policy();
    let Some(selector) = policy.account_for_model(model) else {
        let profiles = list_cursor_accounts()?;
        if let Some(profile) = profiles.iter().find(|profile| profile.active) {
            // When an account pool exists, use the active profile from the
            // same snapshot as its id. This avoids pairing a bearer loaded
            // before a hot switch with the newly active profile. Refreshing
            // through the account-aware helper keeps the compatibility
            // `auth.json` mirror untouched for inactive profiles.
            let auth = if profile
                .auth
                .expires
                .is_some_and(|expires| expires <= now_ms() + REFRESH_EXPIRY_SKEW_MS)
            {
                refresh_cursor_account_for_usage(profile)?
            } else {
                profile.auth.clone()
            };
            return Ok(Some(CursorAuthSelection {
                auth,
                account_id: Some(profile.id.clone()),
                active: true,
            }));
        }

        // No registry profile exists (for example an upgrade install using
        // the official Cursor keychain). Preserve the historical loader and
        // leave the account id unset; the caller falls back to a bearer digest.
        let auth = load_cursor_auth()?;
        let Some(auth) = auth else {
            return Ok(None);
        };
        return Ok(Some(CursorAuthSelection {
            auth,
            account_id: None,
            active: true,
        }));
    };

    let profiles = list_cursor_accounts()?;
    let matches: Vec<_> = profiles
        .iter()
        .filter(|profile| {
            config::account_selector_matches(
                selector,
                &profile.id,
                profile.label.as_deref(),
                profile.auth.email.as_deref(),
            )
        })
        .collect();
    let profile = match matches.as_slice() {
        [] => {
            anyhow::bail!(
                "Cursor model account mapping for {model:?} refers to unknown account {selector:?}"
            );
        }
        [profile] => *profile,
        _ => {
            let ids = matches
                .iter()
                .map(|profile| profile.id.as_str())
                .collect::<Vec<_>>()
                .join(", ");
            anyhow::bail!(
                "Cursor model account mapping for {model:?} is ambiguous for {selector:?}: {ids}"
            );
        }
    };

    // Refresh this profile in place when its JWT is near expiry.  The helper
    // performs a CAS against accounts.json and only updates auth.json when
    // this profile is active, so an inactive model route never hot-switches
    // the process-wide account.
    let auth = if profile
        .auth
        .expires
        .is_some_and(|expires| expires <= now_ms() + REFRESH_EXPIRY_SKEW_MS)
    {
        refresh_cursor_account_for_usage(profile)?
    } else {
        profile.auth.clone()
    };
    Ok(Some(CursorAuthSelection {
        auth,
        account_id: Some(profile.id.clone()),
        active: profile.active,
    }))
}

/// Return the active id without exposing the credential.  This is useful for
/// TUI selection state and for diagnostics.
pub fn active_cursor_account_id() -> anyhow::Result<Option<String>> {
    Ok(current_cursor_account()?.map(|profile| profile.id))
}

/// Persist `auth` as the active credential.  This preserves existing
/// `cursor auth login` semantics (new requests use the new login immediately)
/// while retaining the previous login in the registry so it can be selected
/// again later.  `cursor auth add` appends without changing the active login.
pub fn save_cursor_auth_as_active(
    auth: StoredCursorAuth,
    label: Option<String>,
) -> anyhow::Result<CursorAuth> {
    if auth.access_token.trim().is_empty() {
        anyhow::bail!("Cursor auth accessToken is required");
    }
    // A failed/expired previous login must not prevent a new browser login
    // from replacing it.
    // Refresh before taking the registry lock; the lock is also used by the
    // refresh commit path and is therefore not re-entrant.
    // Warm a near-expiry token before taking the registry lock. The value is
    // deliberately not used as a fallback below: if logout wins the race,
    // the locked raw read must remain empty rather than resurrecting the old
    // account from this pre-lock snapshot.
    let _ = load_auth_for_registry_sync();
    let _registry_lock = lock_account_registry()?;
    let mut stored = load_stored_accounts()?.unwrap_or_default();
    let previous = load_auth_for_registry_raw();
    sync_active_registry(&mut stored, previous.clone());
    // Preserve the account being replaced.  This is what makes a regular
    // `cursor auth login` behave like the historical account switch while
    // still allowing the user to switch back from the new registry.
    if let Some(previous) = previous.as_ref()
        && !previous.access_token.trim().is_empty()
    {
        let previous_stored = StoredCursorAuth {
            access_token: previous.access_token.clone(),
            refresh_token: previous.refresh_token.clone(),
            api_key: previous.api_key.clone(),
        };
        // Prefer the active registry id (including a user-supplied custom id)
        // when it still identifies this credential. A re-login should update
        // that entry rather than adding a second digest-keyed profile.
        let previous_id = stored
            .active_id
            .clone()
            .filter(|id| {
                stored
                    .accounts
                    .iter()
                    .find(|account| &account.id == id)
                    .is_some_and(|account| {
                        stored_auth_identity_matches(&account.auth, &previous_stored)
                    })
            })
            .or_else(|| {
                stored
                    .accounts
                    .iter()
                    .find(|account| stored_auth_identity_matches(&account.auth, &previous_stored))
                    .map(|account| account.id.clone())
            })
            .unwrap_or_else(|| stored_account_id(&previous_stored));
        let previous_label = stored
            .accounts
            .iter()
            .find(|account| account.id == previous_id)
            .and_then(|account| account.label.clone())
            .or_else(|| previous.email.clone());
        upsert_stored_account(
            &mut stored,
            StoredCursorAccount {
                id: previous_id.clone(),
                label: previous_label,
                auth: previous_stored,
            },
        );
        if stored.active_id.is_none() {
            stored.active_id = Some(previous_id);
        }
    }
    let proposed_id = stored_account_id(&auth);
    // Preserve hand-authored/legacy ids when a normal login rotates the same
    // account's credentials, just as `auth add` does.
    let id = stored
        .accounts
        .iter()
        .find(|account| {
            account.id == proposed_id || stored_auth_identity_matches(&account.auth, &auth)
        })
        .map(|account| account.id.clone())
        .unwrap_or(proposed_id);
    let saved = file_store().save_auth(auth.clone())?;
    let account_label = normalize_account_label(label)
        .or_else(|| {
            stored
                .accounts
                .iter()
                .find(|account| account.id == id)
                .and_then(|account| normalize_account_label(account.label.clone()))
        })
        .or_else(|| saved.email.clone());
    let account = StoredCursorAccount {
        id: id.clone(),
        label: account_label,
        auth,
    };
    upsert_stored_account(&mut stored, account);
    stored.active_id = Some(id);
    save_stored_accounts(&stored)?;
    // A fresh interactive login may change the account's entitlement set.
    // Invalidate only this account's richer catalog; snapshots for other
    // saved accounts remain warm for fast TUI switching.
    crate::providers::cursor::catalog::clear_for_account(&saved.access_token);
    crate::providers::cursor::model::observe_live_usable_models_account(&saved.access_token);
    Ok(saved)
}

/// Append a Cursor login to the account registry without changing the active
/// credential. Re-adding the same identity updates its credentials instead of
/// creating duplicates. The first account is activated automatically.
pub fn add_cursor_auth(
    auth: StoredCursorAuth,
    label: Option<String>,
) -> anyhow::Result<CursorAuth> {
    if auth.access_token.trim().is_empty() {
        anyhow::bail!("Cursor auth accessToken is required");
    }
    if env_cursor_token_present() {
        anyhow::bail!(
            "An environment Cursor token is active; unset CCP_CURSOR_AUTH_TOKEN/CURSOR_AUTH_TOKEN or CCP_CURSOR_API_KEY/CURSOR_API_KEY before adding accounts"
        );
    }
    // An expired active token is still a valid registry entry to migrate; its
    // refresh failure should not block adding another account.
    // Include credentials supplied by the official Cursor CLI fallback when
    // the proxy's own active file is empty; adding a second account should
    // never silently drop the first login.
    // Read/refresh before locking, then prefer the raw mirror after locking.
    // Warm a near-expiry token before taking the registry lock, but never use
    // this pre-lock snapshot as a fallback after a concurrent logout.
    let _ = load_auth_for_registry_sync();
    let _registry_lock = lock_account_registry()?;
    let mut stored = load_stored_accounts()?.unwrap_or_default();
    let previous = load_auth_for_registry_raw();
    sync_active_registry(&mut stored, previous.clone());
    // Migrate a pre-multi-account active login before replacing it with the
    // newly added account.
    if stored.accounts.is_empty()
        && let Some(previous) = previous.as_ref()
        && !previous.access_token.trim().is_empty()
    {
        let previous_stored = StoredCursorAuth {
            access_token: previous.access_token.clone(),
            refresh_token: previous.refresh_token.clone(),
            api_key: previous.api_key.clone(),
        };
        // Preserve a user-facing/legacy id when the account already exists in
        // the registry.  Falling back to the bearer digest is only needed for
        // a pre-registry login; otherwise a normal account switch could leave
        // a duplicate entry for the same identity when it had a custom id.
        let previous_id = stored
            .accounts
            .iter()
            .find(|account| stored_auth_identity_matches(&account.auth, &previous_stored))
            .map(|account| account.id.clone())
            .unwrap_or_else(|| stored_account_id(&previous_stored));
        stored.accounts.push(StoredCursorAccount {
            id: previous_id.clone(),
            label: previous.email.clone(),
            auth: previous_stored,
        });
        stored.active_id = Some(previous_id);
    }
    let proposed_id = stored_account_id(&auth);
    let account_token_for_catalog = auth.access_token.clone();
    // Keep hand-authored/legacy ids stable when the bearer rotates. New
    // registry entries use the digest, while an existing entry may have a
    // shorter id from an earlier version of the proxy.
    let id = stored
        .accounts
        .iter()
        .find(|account| {
            account.id == proposed_id || stored_auth_identity_matches(&account.auth, &auth)
        })
        .map(|account| account.id.clone())
        .unwrap_or(proposed_id);
    // `add` keeps the selected account active. When the newly authenticated
    // credentials resolve to that same account identity, however, the active
    // compatibility mirror must also receive the rotated access/refresh
    // tokens. Otherwise the next registry sync would overwrite this fresh
    // entry with the stale `auth.json` credential.
    let replaces_active = stored.active_id.as_deref() == Some(id.as_str());
    let account_label = normalize_account_label(label)
        .or_else(|| {
            stored
                .accounts
                .iter()
                .find(|account| account.id == id)
                .and_then(|account| normalize_account_label(account.label.clone()))
        })
        .or_else(|| enrich(auth.clone(), accounts_path().to_string_lossy().into_owned()).email);
    let account = StoredCursorAccount {
        id: id.clone(),
        label: account_label,
        auth,
    };
    upsert_stored_account(&mut stored, account);
    let first_account = stored.active_id.is_none();
    if first_account {
        stored.active_id = Some(id.clone());
    }
    save_stored_accounts(&stored)?;
    // Re-adding an existing account is a credential/entitlement refresh. Do
    // not reuse its previous AvailableModels snapshot, while preserving the
    // catalog cache for every other account in the pool.
    crate::providers::cursor::catalog::clear_for_account(&account_token_for_catalog);
    if first_account || replaces_active {
        let saved = file_store().save_auth(
            stored
                .accounts
                .iter()
                .find(|item| item.id == id)
                .map(|item| item.auth.clone())
                .expect("just inserted first Cursor account"),
        )?;
        crate::providers::cursor::model::observe_live_usable_models_account(&saved.access_token);
        Ok(saved)
    } else {
        Ok(enrich(
            stored
                .accounts
                .iter()
                .find(|item| item.id == id)
                .map(|item| item.auth.clone())
                .expect("just inserted Cursor account"),
            accounts_path().to_string_lossy().into_owned(),
        ))
    }
}

/// Switch the active account by id and hot-write `auth.json`; running proxy
/// requests pick this up on their next request without a process restart.
pub fn switch_cursor_account(id: &str) -> anyhow::Result<CursorAccountProfile> {
    let id = id.trim();
    if id.is_empty() {
        anyhow::bail!("Cursor account id is required");
    }
    if env_cursor_token_present() {
        anyhow::bail!(
            "An environment Cursor token is active; unset CCP_CURSOR_AUTH_TOKEN/CURSOR_AUTH_TOKEN or CCP_CURSOR_API_KEY/CURSOR_API_KEY before switching accounts"
        );
    }
    let _registry_lock = lock_account_registry()?;
    let mut stored = load_stored_accounts()?.unwrap_or_default();
    let active = load_auth_for_registry_raw();
    sync_active_registry(&mut stored, active.clone());
    if stored.accounts.is_empty()
        && let Some(active) = active
        && !active.access_token.trim().is_empty()
    {
        let active_stored = StoredCursorAuth {
            access_token: active.access_token,
            refresh_token: active.refresh_token,
            api_key: active.api_key,
        };
        let active_id = stored_account_id(&active_stored);
        stored.active_id = Some(active_id.clone());
        stored.accounts.push(StoredCursorAccount {
            id: active_id,
            label: active.email,
            auth: active_stored,
        });
    }
    let account = stored
        .accounts
        .iter()
        .find(|account| account.id == id)
        .cloned()
        .ok_or_else(|| anyhow::anyhow!("Cursor account not found: {id}"))?;
    let saved = file_store().save_auth(account.auth.clone())?;
    stored.active_id = Some(account.id.clone());
    save_stored_accounts(&stored)?;
    crate::providers::cursor::model::observe_live_usable_models_account(&saved.access_token);
    Ok(CursorAccountProfile {
        id: account.id,
        label: account.label,
        auth: saved,
        active: true,
    })
}

/// Remove a persisted account and return the account that remains active.
/// Removing the active account immediately activates the first remaining
/// account, if any; removing an inactive account leaves the current account
/// and its model catalog untouched.
pub fn remove_cursor_account(id: &str) -> anyhow::Result<Option<CursorAccountProfile>> {
    let id = id.trim();
    if id.is_empty() {
        anyhow::bail!("Cursor account id is required");
    }
    if env_cursor_token_present() {
        anyhow::bail!(
            "An environment Cursor token is active; unset CCP_CURSOR_AUTH_TOKEN/CURSOR_AUTH_TOKEN or CCP_CURSOR_API_KEY/CURSOR_API_KEY before removing accounts"
        );
    }
    let _registry_lock = lock_account_registry()?;
    let mut stored = load_stored_accounts()?.unwrap_or_default();
    let active = load_auth_for_registry_raw();
    sync_active_registry(&mut stored, active);
    let before = stored.accounts.len();
    let removed_account = stored
        .accounts
        .iter()
        .find(|account| account.id == id)
        .cloned();
    stored.accounts.retain(|account| account.id != id);
    if stored.accounts.len() == before {
        anyhow::bail!("Cursor account not found: {id}");
    }
    if let Some(account) = removed_account.as_ref() {
        // Remove stale model-account selectors before committing the account
        // deletion.  If config persistence fails, the account registry is
        // left untouched and the caller can retry the complete operation.
        // A broad selector may also match an account that remains after this
        // deletion; preserve that rule so a now-unique route keeps working.
        let registry_source = accounts_path().to_string_lossy().into_owned();
        let account_auth = enrich(account.auth.clone(), registry_source.clone());
        let remaining_identities = stored
            .accounts
            .iter()
            .map(|remaining| {
                let auth = enrich(remaining.auth.clone(), registry_source.clone());
                (remaining.id.clone(), remaining.label.clone(), auth.email)
            })
            .collect::<Vec<_>>();
        config::remove_cursor_model_account_routes_for_account_with_remaining(
            &account.id,
            account.label.as_deref(),
            account_auth.email.as_deref(),
            |selector| {
                remaining_identities.iter().any(|(id, label, email)| {
                    config::account_selector_matches(
                        selector,
                        id,
                        label.as_deref(),
                        email.as_deref(),
                    )
                })
            },
        )?;
    }
    let was_active = stored.active_id.as_deref() == Some(id);
    let mut active_account = stored
        .active_id
        .as_deref()
        .and_then(|active| stored.accounts.iter().find(|account| account.id == active))
        .cloned();
    if was_active {
        active_account = stored.accounts.first().cloned();
        stored.active_id = active_account.as_ref().map(|account| account.id.clone());
        if let Some(account) = active_account.as_ref() {
            let _ = file_store().save_auth(account.auth.clone())?;
        } else {
            file_store().clear_auth()?;
        }
    } else if stored
        .active_id
        .as_ref()
        .is_some_and(|active| !stored.accounts.iter().any(|account| &account.id == active))
    {
        stored.active_id = stored.accounts.first().map(|account| account.id.clone());
        active_account = stored.accounts.first().cloned();
    }
    save_stored_accounts(&stored)?;
    // Drop any richer catalog tied to the removed account. Other account
    // snapshots remain available for immediate switching.
    if let Some(account) = removed_account.as_ref() {
        crate::providers::cursor::catalog::clear_for_account(&account.auth.access_token);
    }
    if let Some(account) = active_account.as_ref() {
        crate::providers::cursor::model::observe_live_usable_models_account(
            &account.auth.access_token,
        );
    } else {
        crate::providers::cursor::model::clear_live_usable_models_account();
    }
    Ok(active_account.map(|account| CursorAccountProfile {
        id: account.id,
        label: account.label,
        auth: enrich(account.auth, accounts_path().to_string_lossy().into_owned()),
        active: true,
    }))
}

pub fn load_cursor_auth() -> anyhow::Result<Option<CursorAuth>> {
    let result = (|| {
        if let Some(auth) = load_env_cursor_auth()? {
            return Ok(Some(auth));
        }
        if let Some(auth) = file_store().load_auth()? {
            return Ok(Some(auth));
        }
        if let Some(auth) = load_active_registry_auth()? {
            return Ok(Some(auth));
        }
        // Optional: reuse official Cursor CLI keychain when proxy store is empty.
        if cli_keychain_fallback_enabled()
            && let Some(auth) = load_official_cli_keychain_auth()?
        {
            return Ok(Some(auth));
        }
        // Non-macOS / file-store CLI credentials (~/.config/cursor/auth.json).
        if cli_keychain_fallback_enabled()
            && let Some(auth) = load_official_cli_auth_json()?
        {
            return Ok(Some(auth));
        }
        Ok(None)
    })();

    // Keep model discovery aligned with the credentials used by requests. A
    // hot account switch retires the old catalog before any unkeyed listing
    // helper (TUI/registry) can read it.
    match &result {
        Ok(Some(auth)) => {
            crate::providers::cursor::model::observe_live_usable_models_account(&auth.access_token);
        }
        Ok(None) => {
            crate::providers::cursor::model::clear_live_usable_models_account();
            crate::providers::cursor::catalog::clear();
        }
        Err(_) => {}
    }
    result
}

/// Load the login state written by the Cursor desktop app on macOS.
///
/// This is intentionally a read-only, best-effort fallback for dashboard
/// consumers. The proxy's own auth store and the official Agent credentials
/// remain higher priority, so merely having Cursor Desktop open never changes
/// the credentials used by an existing proxy session.
pub fn load_cursor_desktop_auth() -> anyhow::Result<Option<CursorAuth>> {
    let Some(path) = cursor_desktop_state_db_path() else {
        return Ok(None);
    };
    if !path.is_file() {
        return Ok(None);
    }

    let sqlite = if std::path::Path::new("/usr/bin/sqlite3").is_file() {
        "/usr/bin/sqlite3"
    } else if std::path::Path::new("/opt/homebrew/bin/sqlite3").is_file() {
        "/opt/homebrew/bin/sqlite3"
    } else if std::path::Path::new("/usr/local/bin/sqlite3").is_file() {
        "/usr/local/bin/sqlite3"
    } else {
        "sqlite3"
    };
    let output = run_desktop_state_query(
        sqlite,
        &path,
        "SELECT hex(key), hex(value) FROM ItemTable WHERE key LIKE 'cursorAuth/%';",
    );
    let Some(output) = output else {
        return Ok(None);
    };
    if !output.status.success() {
        return Ok(None);
    }

    let mut values = std::collections::HashMap::new();
    for line in String::from_utf8_lossy(&output.stdout).lines() {
        let Some((encoded_key, encoded_value)) = line.split_once('\t') else {
            continue;
        };
        let Some(key) = decode_hex_text(encoded_key) else {
            continue;
        };
        let Some(value) = decode_hex_text(encoded_value) else {
            continue;
        };
        let Some(key) = key.strip_prefix("cursorAuth/") else {
            continue;
        };
        values.insert(key.to_string(), value);
    }
    let access_token = values
        .get("accessToken")
        .map(String::as_str)
        .filter(|token| !token.trim().is_empty())
        .map(str::to_string);
    let Some(access_token) = access_token else {
        return Ok(None);
    };
    let refresh_token = values
        .get("refreshToken")
        .map(String::as_str)
        .map(str::trim)
        .filter(|token| !token.is_empty())
        .map(str::to_string);

    let mut auth = enrich(
        StoredCursorAuth {
            access_token,
            refresh_token,
            api_key: None,
        },
        format!("cursor-desktop:{}", path.display()),
    );
    if let Some(email) = values
        .get("cachedEmail")
        .map(String::as_str)
        .map(str::trim)
        .filter(|email| !email.is_empty())
    {
        auth.email = Some(email.to_string());
    }
    Ok(Some(auth))
}

fn run_desktop_state_query(
    sqlite: &str,
    path: &std::path::Path,
    query: &str,
) -> Option<std::process::Output> {
    let mut child = Command::new(sqlite)
        .args(["-readonly", "-batch", "-noheader", "-separator", "\t"])
        .arg(path)
        .arg(query)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .ok()?;
    let deadline = Instant::now() + DESKTOP_STATE_DB_QUERY_TIMEOUT;
    loop {
        match child.try_wait() {
            Ok(Some(_)) => return child.wait_with_output().ok(),
            Ok(None) if Instant::now() >= deadline => {
                let _ = child.kill();
                let _ = child.wait();
                return None;
            }
            Ok(None) => thread::sleep(Duration::from_millis(20)),
            Err(_) => {
                let _ = child.kill();
                let _ = child.wait();
                return None;
            }
        }
    }
}

fn decode_hex_text(raw: &str) -> Option<String> {
    let raw = raw.trim();
    if raw.len() % 2 != 0 {
        return None;
    }
    let mut bytes = Vec::with_capacity(raw.len() / 2);
    for index in (0..raw.len()).step_by(2) {
        bytes.push(u8::from_str_radix(&raw[index..index + 2], 16).ok()?);
    }
    String::from_utf8(bytes).ok()
}

fn cursor_desktop_state_db_path() -> Option<std::path::PathBuf> {
    if let Some(path) = std::env::var_os("CCP_CURSOR_STATE_DB") {
        let path = std::path::PathBuf::from(path);
        return (!path.as_os_str().is_empty()).then_some(path);
    }
    #[cfg(target_os = "macos")]
    {
        dirs_home().map(|home| {
            home.join("Library/Application Support/Cursor/User/globalStorage/state.vscdb")
        })
    }
    #[cfg(not(target_os = "macos"))]
    {
        None
    }
}

fn cli_keychain_fallback_enabled() -> bool {
    match std::env::var("CCP_CURSOR_CLI_KEYCHAIN_FALLBACK") {
        Ok(raw) => matches!(
            raw.trim().to_ascii_lowercase().as_str(),
            "1" | "true" | "yes" | "on" | ""
        ),
        // Default on so `agent` login / CLI auth.json can power the proxy without re-login.
        Err(_) => true,
    }
}

/// Read Cursor Agent's Keychain item (`cursor-access-token` / `cursor-user`).
fn load_official_cli_keychain_auth() -> anyhow::Result<Option<CursorAuth>> {
    #[cfg(target_os = "macos")]
    {
        use crate::auth::{Keychain, SystemKeychain};
        let raw = match SystemKeychain.read("cursor-access-token", "cursor-user") {
            Ok(v) => v,
            Err(_) => return Ok(None),
        };
        let Some(token) = raw.filter(|t| !t.trim().is_empty()) else {
            return Ok(None);
        };
        // CLI sometimes stores a bare JWT, sometimes JSON with accessToken.
        let mut stored = if token.trim_start().starts_with('{') {
            match serde_json::from_str::<StoredCursorAuth>(&token) {
                Ok(s) if !s.access_token.trim().is_empty() => s,
                _ => {
                    // Try common CLI shapes.
                    let parsed: serde_json::Value = match serde_json::from_str(&token) {
                        Ok(v) => v,
                        Err(_) => return Ok(None),
                    };
                    let access = parsed
                        .get("accessToken")
                        .or_else(|| parsed.get("access_token"))
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_string();
                    if access.is_empty() {
                        return Ok(None);
                    }
                    StoredCursorAuth {
                        access_token: access,
                        refresh_token: parsed
                            .get("refreshToken")
                            .or_else(|| parsed.get("refresh_token"))
                            .and_then(|v| v.as_str())
                            .map(str::to_string),
                        api_key: parsed
                            .get("apiKey")
                            .or_else(|| parsed.get("api_key"))
                            .and_then(|v| v.as_str())
                            .map(str::to_string),
                    }
                }
            }
        } else {
            StoredCursorAuth {
                access_token: token,
                refresh_token: None,
                api_key: None,
            }
        };
        if stored.api_key.is_none()
            && (!cursor_access_token_is_session(&stored.access_token)
                || stored.refresh_token.is_none())
        {
            stored.api_key = SystemKeychain
                .read("cursor-api-key", "cursor-user")
                .ok()
                .flatten()
                .map(|k| k.trim().to_string())
                .filter(|k| !k.is_empty());
        }
        if stored.refresh_token.is_none() {
            stored.refresh_token = SystemKeychain
                .read("cursor-refresh-token", "cursor-user")
                .ok()
                .flatten()
                .map(|t| t.trim().to_string())
                .filter(|t| !t.is_empty());
        }
        Ok(Some(enrich(
            stored,
            "macos-keychain:cursor-access-token".to_string(),
        )))
    }
    #[cfg(not(target_os = "macos"))]
    {
        Ok(None)
    }
}

/// Read official Cursor CLI `auth.json` (Linux/Windows / file credential store).
fn load_official_cli_auth_json() -> anyhow::Result<Option<CursorAuth>> {
    let candidates = official_cli_auth_json_candidates();
    for path in candidates {
        let Ok(raw) = std::fs::read_to_string(&path) else {
            continue;
        };
        let parsed: serde_json::Value = match serde_json::from_str(&raw) {
            Ok(v) => v,
            Err(_) => continue,
        };
        let access = parsed
            .get("accessToken")
            .or_else(|| parsed.get("access_token"))
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        if access.is_empty() {
            continue;
        }
        let stored = StoredCursorAuth {
            access_token: access,
            refresh_token: parsed
                .get("refreshToken")
                .or_else(|| parsed.get("refresh_token"))
                .and_then(|v| v.as_str())
                .map(str::to_string),
            api_key: parsed
                .get("apiKey")
                .or_else(|| parsed.get("api_key"))
                .and_then(|v| v.as_str())
                .map(str::to_string),
        };
        return Ok(Some(enrich(
            stored,
            format!("cli-auth.json:{}", path.display()),
        )));
    }
    Ok(None)
}

fn official_cli_auth_json_candidates() -> Vec<std::path::PathBuf> {
    let mut out = Vec::new();
    if let Some(home) = dirs_home() {
        out.push(home.join(".config/cursor/auth.json"));
        out.push(home.join(".cursor/auth.json"));
    }
    if let Ok(xdg) = std::env::var("XDG_CONFIG_HOME") {
        out.insert(0, std::path::PathBuf::from(xdg).join("cursor/auth.json"));
    }
    if let Ok(appdata) = std::env::var("APPDATA") {
        out.push(std::path::PathBuf::from(appdata).join("Cursor/auth.json"));
    }
    out
}

fn dirs_home() -> Option<std::path::PathBuf> {
    std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(std::path::PathBuf::from)
}

/// Force a refresh from the file/keychain store (ignores env-only tokens).
/// Pass the bearer token that 401'd so an already-rotated or hot-swapped
/// store is returned as-is instead of burning another rotation.
pub fn force_refresh_cursor_auth(
    failed_access_token: Option<&str>,
) -> anyhow::Result<Option<CursorAuth>> {
    if env_cursor_token().is_some() {
        anyhow::bail!(
            "CCP_CURSOR_AUTH_TOKEN/CURSOR_AUTH_TOKEN is set; those tokens cannot be refreshed. Unset env and use `claude-cursor-proxy cursor auth login`, or supply a fresh token."
        );
    }
    if let Some(api_key) = env_cursor_api_key() {
        let auth = get_or_exchange_env_api_key(&api_key, failed_access_token)?;
        if let Some(ref a) = auth {
            crate::providers::cursor::model::observe_live_usable_models_account(&a.access_token);
        }
        return Ok(auth);
    }
    // A model-specific route may be using an inactive account.  Refresh that
    // registry entry in place instead of rotating whichever account happens
    // to be mirrored by auth.json.  Matching the failed bearer also protects
    // against a concurrent account switch or refresh race.
    if let Some(failed) = failed_access_token
        .map(str::trim)
        .filter(|token| !token.is_empty())
    {
        if let Ok(profiles) = list_cursor_accounts() {
            let registry_source = accounts_path().to_string_lossy().into_owned();
            let failed_digest = cursor_account_digest(failed);
            if let Some(profile) = profiles.iter().find(|profile| {
                profile.auth.source == registry_source
                    && (profile.auth.access_token == failed
                        || cursor_account_digest(&profile.auth.access_token) == failed_digest)
            }) {
                return force_refresh_cursor_account(&profile.id, Some(failed));
            }
            // When a persistent pool exists but the failed bearer belongs to
            // no current profile, falling back to auth.json could refresh the
            // process-wide active account for an inactive model route. Keep
            // the 401 scoped to the original request instead.
            if profiles
                .iter()
                .any(|profile| profile.auth.source == registry_source)
            {
                return Ok(None);
            }
        }
    }
    let result = file_store().force_refresh(failed_access_token);
    match &result {
        Ok(Some(auth)) => {
            crate::providers::cursor::model::observe_live_usable_models_account(&auth.access_token);
        }
        Ok(None) => crate::providers::cursor::model::clear_live_usable_models_account(),
        Err(_) => {}
    }
    result
}

/// Force-refresh one persisted account without changing the active account.
/// This is used by request retries after a 401 on a model pinned to an
/// inactive profile.  The registry lock spans the refresh and compare-and-set
/// commit because Cursor refresh tokens may be single-use.
pub fn force_refresh_cursor_account(
    account_id: &str,
    failed_access_token: Option<&str>,
) -> anyhow::Result<Option<CursorAuth>> {
    if env_cursor_token_present() {
        anyhow::bail!(
            "An environment Cursor token is active; unset CCP_CURSOR_AUTH_TOKEN/CURSOR_AUTH_TOKEN or CCP_CURSOR_API_KEY/CURSOR_API_KEY before refreshing an account"
        );
    }
    let account_id = account_id.trim();
    if account_id.is_empty() {
        anyhow::bail!("Cursor account id is required");
    }
    let _flight = refresh_single_flight();
    let _registry_lock = lock_account_registry()?;
    let stored = load_stored_accounts()?.unwrap_or_default();
    let Some(index) = stored
        .accounts
        .iter()
        .position(|account| account.id == account_id)
    else {
        anyhow::bail!("Cursor account not found: {account_id}");
    };
    let old = stored.accounts[index].auth.clone();
    if failed_access_token
        .map(str::trim)
        .is_some_and(|failed| !failed.is_empty() && failed != old.access_token)
    {
        // Another worker already rotated this profile; return the freshest
        // stored credential and avoid spending a second refresh token.
        return Ok(Some(enrich(
            old,
            accounts_path().to_string_lossy().into_owned(),
        )));
    }
    if old.refresh_token.is_none() && old.api_key.is_none() {
        return Ok(Some(enrich(
            old,
            accounts_path().to_string_lossy().into_owned(),
        )));
    }
    let refreshed = match refresh_or_exchange(old.refresh_token.as_deref(), old.api_key.as_deref())
    {
        Ok(Some(value)) => value,
        Ok(None) => {
            return Ok(Some(enrich(
                old,
                accounts_path().to_string_lossy().into_owned(),
            )));
        }
        Err(error) => return Err(error).context("Cursor account refresh failed"),
    };
    let refresh_token = resolve_next_refresh_token(
        &refreshed,
        old.refresh_token.as_deref(),
        old.api_key.is_some(),
    );
    let next = StoredCursorAuth {
        access_token: refreshed.access_token,
        refresh_token,
        api_key: old.api_key.clone(),
    };
    if (cursor_token_has_stable_identity(&old.access_token)
        || cursor_token_has_stable_identity(&next.access_token))
        && cursor_account_digest(&old.access_token) != cursor_account_digest(&next.access_token)
    {
        anyhow::bail!("Cursor account refresh returned a different account identity");
    }
    // Re-read under the same lock before commit to make the failed-token CAS
    // explicit even if the registry was edited by another process between
    // the initial load and the upstream response.
    let mut latest = load_stored_accounts()?.unwrap_or_default();
    let Some(account) = latest
        .accounts
        .iter_mut()
        .find(|account| account.id == account_id)
    else {
        anyhow::bail!("Cursor account no longer exists: {account_id}");
    };
    if account.auth.access_token != old.access_token {
        return Ok(Some(enrich(
            account.auth.clone(),
            accounts_path().to_string_lossy().into_owned(),
        )));
    }
    account.auth = next.clone();
    let active = latest.active_id.as_deref() == Some(account_id);
    if active {
        file_store().save_auth(next.clone())?;
    }
    save_stored_accounts(&latest)?;
    let saved = enrich(next, accounts_path().to_string_lossy().into_owned());
    if active {
        crate::providers::cursor::model::observe_live_usable_models_account(&saved.access_token);
    }
    Ok(Some(saved))
}

/// Refresh one account without switching the process-wide active account.
///
/// Account usage is intentionally allowed to inspect inactive profiles. A
/// profile can outlive its access JWT while its refresh token remains valid;
/// callers should use this helper before dashboard requests so one stale
/// account does not require a global `auth use` round trip. Rotated
/// credentials are persisted back to `accounts.json`, and to `auth.json` only
/// when the account is still active at commit time.
pub fn refresh_cursor_account_for_usage(
    profile: &CursorAccountProfile,
) -> anyhow::Result<CursorAuth> {
    // Environment credentials have no refresh token and intentionally shadow
    // the persistent account pool.
    if profile.auth.source == "environment" {
        return Ok(profile.auth.clone());
    }
    let Some(profile_expires) = profile.auth.expires else {
        return Ok(profile.auth.clone());
    };
    if profile_expires > now_ms() + REFRESH_EXPIRY_SKEW_MS {
        return Ok(profile.auth.clone());
    }

    // Serialize refresh-token rotation in this process. Cursor invalidates a
    // previous refresh token in some deployments, so concurrent workers for
    // the same account must not spend two rotations.
    let _flight = refresh_single_flight();

    // Serialize the complete re-check/network/CAS sequence across proxy
    // processes. Cursor refresh tokens can be one-shot; taking the registry
    // lock before the request prevents two TUI/CLI workers from consuming the
    // same refresh token concurrently. Account management uses the same lock
    // and only performs raw reads while holding it, so this cannot recurse.
    let _registry_lock = lock_account_registry()?;
    // Prefer the latest registry entry in case a previous usage worker or a
    // concurrent account switch already updated this profile.
    let stored_before_refresh = load_stored_accounts()?.and_then(|stored| {
        stored
            .accounts
            .into_iter()
            .find(|item| item.id == profile.id)
    });
    let (old, registry_backed) = match stored_before_refresh {
        Some(account) => (
            enrich(account.auth, accounts_path().to_string_lossy().into_owned()),
            true,
        ),
        None if profile.active => (profile.auth.clone(), false),
        None => {
            anyhow::bail!("Cursor account no longer exists: {}", profile.id);
        }
    };
    if old.refresh_token.is_none() && old.api_key.is_none() {
        return Ok(old);
    }
    if let Some(expires) = old.expires
        && expires > now_ms() + REFRESH_EXPIRY_SKEW_MS
    {
        return Ok(old);
    }

    let refreshed = match refresh_or_exchange(old.refresh_token.as_deref(), old.api_key.as_deref())
    {
        Ok(Some(refreshed)) => refreshed,
        Ok(None) if old.expires.is_some_and(|expires| expires <= now_ms()) => {
            anyhow::bail!(
                "Cursor access token expired and account refresh was rejected for {}",
                profile.id
            )
        }
        Ok(None) => return Ok(old),
        Err(error) if old.expires.is_some_and(|expires| expires <= now_ms()) => {
            return Err(error).context(format!(
                "Cursor account refresh failed after access token expiry ({})",
                profile.id
            ));
        }
        Err(_) => return Ok(old),
    };
    let refresh_token = resolve_next_refresh_token(
        &refreshed,
        old.refresh_token.as_deref(),
        old.api_key.is_some(),
    );
    let next = StoredCursorAuth {
        access_token: refreshed.access_token,
        refresh_token,
        api_key: old.api_key.clone(),
    };
    // A refresh response must not silently move an account's identity to a
    // different JWT subject. Opaque tokens have no stable claims, so the
    // account id/CAS below remains the authority for that legacy shape.
    if (cursor_token_has_stable_identity(&old.access_token)
        || cursor_token_has_stable_identity(&next.access_token))
        && cursor_account_digest(&old.access_token) != cursor_account_digest(&next.access_token)
    {
        anyhow::bail!("Cursor account refresh returned a different account identity");
    }

    let mut stored = load_stored_accounts()?.unwrap_or_default();
    if registry_backed {
        let account = stored
            .accounts
            .iter_mut()
            .find(|account| account.id == profile.id)
            .ok_or_else(|| anyhow::anyhow!("Cursor account no longer exists: {}", profile.id))?;
        // Compare the bearer captured before the network call. If another
        // worker rotated or switched this account, its result is already the
        // freshest credential and must win over this response.
        if account.auth.access_token != old.access_token {
            return Ok(enrich(
                account.auth.clone(),
                accounts_path().to_string_lossy().into_owned(),
            ));
        }
        account.auth = next.clone();
        let active = stored.active_id.as_deref() == Some(profile.id.as_str());
        if active {
            file_store().save_auth(next.clone())?;
        }
        save_stored_accounts(&stored)?;
        let saved = enrich(next, accounts_path().to_string_lossy().into_owned());
        if active {
            crate::providers::cursor::model::observe_live_usable_models_account(
                &saved.access_token,
            );
        }
        Ok(saved)
    } else {
        // Upgrade installs can expose one active auth.json profile before the
        // registry has been created. Refresh that mirror with a CAS so a hot
        // `auth use` cannot be overwritten by this network response.
        let store = file_store();
        if let Some(current) = store.load_stored_auth()?
            && current.access_token != old.access_token
        {
            return Ok(enrich(current, store.auth_path()));
        }
        let saved = store.save_auth(next)?;
        Ok(saved)
    }
}

/// Load only the bearer token for call sites that do not need auth metadata.
pub fn load_cursor_token() -> Option<String> {
    load_cursor_auth()
        .ok()
        .flatten()
        .map(|auth| auth.access_token)
}

pub fn save_cursor_auth(auth: StoredCursorAuth) -> anyhow::Result<CursorAuth> {
    save_cursor_auth_as_active(auth, None)
}

pub fn clear_cursor_auth() -> anyhow::Result<()> {
    let _registry_lock = lock_account_registry()?;
    // Write the inactive marker first. If clearing the compatibility mirror
    // fails, the still-valid auth file remains usable and the next registry
    // sync can restore its active marker; a successful logout can never be
    // resurrected from accounts.json.
    let previous_active_id = if let Some(mut stored) = load_stored_accounts()? {
        let previous_active_id = stored.active_id.clone();
        stored.active_id = None;
        save_stored_accounts(&stored)?;
        Some(previous_active_id)
    } else {
        None
    };
    if let Err(error) = file_store().clear_auth() {
        // Preserve the pre-logout state when the mirror cannot be removed;
        // callers can retry without silently losing the selected account.
        if let Some(previous_active_id) = previous_active_id
            && let Ok(Some(mut stored)) = load_stored_accounts()
        {
            stored.active_id = previous_active_id;
            let _ = save_stored_accounts(&stored);
        }
        return Err(error);
    }
    crate::providers::cursor::model::clear_live_usable_models_account();
    crate::providers::cursor::catalog::clear();
    Ok(())
}

pub fn cursor_auth_location() -> String {
    file_store().auth_path()
}

pub fn missing_auth_message() -> String {
    [
        "Cursor authentication was not found.",
        "Run `claude-cursor-proxy cursor auth login`, or set CURSOR_API_KEY / CURSOR_AUTH_TOKEN.",
        "On macOS the proxy also falls back to Cursor Agent Keychain (cursor-access-token) when CCP_CURSOR_CLI_KEYCHAIN_FALLBACK is on (default).",
        "The TUI usage view can also read Cursor Desktop state.vscdb on macOS when the proxy and Agent stores are empty.",
        "On Linux/Windows it also reads ~/.config/cursor/auth.json when that fallback is enabled.",
    ]
    .join(" ")
}

pub fn expired_auth_message(auth: &CursorAuth) -> String {
    let expires = auth
        .expires
        .map(format_unix_ms)
        .unwrap_or_else(|| "unknown".to_string());
    format!(
        "Cursor access token from {} is expired or near expiry ({}). Run `claude-cursor-proxy cursor auth login` again, supply a fresh CCP_CURSOR_AUTH_TOKEN, or unset it and set CURSOR_API_KEY.",
        auth.source, expires
    )
}

pub fn create_cursor_login() -> CursorLogin {
    let verifier = random_base64_url(32);
    let challenge = base64_url(Sha256::digest(verifier.as_bytes()).as_ref());
    let uuid = uuid::Uuid::new_v4().to_string();
    let login_url = format!(
        "{CURSOR_WEBSITE_URL}/loginDeepControl?challenge={challenge}&uuid={uuid}&mode=login&redirectTarget=cli"
    );
    CursorLogin {
        login_url,
        uuid,
        verifier,
    }
}

pub fn run_cursor_login() -> anyhow::Result<Option<CursorAuth>> {
    run_cursor_login_flow(None, false, None)
}

/// Browser login used by `cursor auth add`.  The login flow is identical to
/// normal login, but the resulting credentials are appended to the registry.
pub fn run_cursor_login_add() -> anyhow::Result<Option<CursorAuth>> {
    run_cursor_login_flow(None, true, None)
}

/// Browser login used by `cursor auth add --label`.  Keeping the label in the
/// same transaction avoids writing the freshly authenticated account once
/// without a label and then issuing a second read/modify/write just to attach
/// metadata.
pub fn run_cursor_login_add_with_label(
    label: Option<String>,
) -> anyhow::Result<Option<CursorAuth>> {
    run_cursor_login_flow(None, true, label)
}

/// Login or add an account using a Cursor user API key (`sk-...`).
pub fn run_cursor_login_with_api_key(
    api_key: &str,
    append: bool,
    label: Option<String>,
) -> anyhow::Result<Option<CursorAuth>> {
    run_cursor_login_flow(Some(api_key), append, label)
}

pub fn run_cursor_login_flow(
    api_key: Option<&str>,
    append: bool,
    label: Option<String>,
) -> anyhow::Result<Option<CursorAuth>> {
    if append && env_cursor_token_present() {
        anyhow::bail!(
            "An environment Cursor token is active; unset CCP_CURSOR_AUTH_TOKEN/CURSOR_AUTH_TOKEN or CCP_CURSOR_API_KEY/CURSOR_API_KEY before adding accounts"
        );
    }

    let (result, key_stored) = if let Some(raw_key) = api_key {
        let key = raw_key.trim();
        if key.is_empty() {
            anyhow::bail!("Cursor API key cannot be empty");
        }
        let exchanged = exchange_user_api_key(key)?.ok_or_else(|| {
            anyhow::anyhow!("Cursor API key exchange rejected. Verify that the key is valid.")
        })?;
        (exchanged, Some(key.to_string()))
    } else {
        let login = create_cursor_login();
        println!("Open this URL to authenticate with Cursor:");
        println!("{}", login.login_url);
        println!();
        if let Err(err) = open_cursor_login_url(&login.login_url) {
            println!("Could not open browser automatically: {err}");
        }
        println!("Waiting for Cursor login...");
        let result = wait_for_cursor_login(&login, 150, |attempt| {
            if attempt > 0 && attempt % 10 == 0 {
                print!(".");
                let _ = std::io::Write::flush(&mut std::io::stdout());
            }
        })?;
        let Some(result) = result else {
            return Ok(None);
        };
        (result, None)
    };

    let stored = StoredCursorAuth {
        access_token: result.access_token.clone(),
        refresh_token: resolve_next_refresh_token(&result, None, key_stored.is_some()),
        api_key: key_stored,
    };
    let saved = if append {
        add_cursor_auth(stored, label)?
    } else {
        save_cursor_auth(stored)?
    };
    Ok(Some(saved))
}

pub fn wait_for_cursor_login(
    login: &CursorLogin,
    max_attempts: usize,
    mut on_progress: impl FnMut(usize),
) -> anyhow::Result<Option<RefreshResponse>> {
    let client = reqwest::blocking::Client::new();
    let base = config::cursor_base_url().trim_end_matches('/').to_string();
    let mut consecutive_errors = 0usize;

    for attempt in 0..max_attempts {
        let delay =
            Duration::from_millis((1000.0 * 1.2_f64.powi(attempt as i32)).min(10_000.0) as u64);
        let url = format!(
            "{base}/auth/poll?uuid={}&verifier={}",
            login.uuid, login.verifier
        );
        match client
            .get(url)
            .header("content-type", "application/json")
            .send()
        {
            Ok(resp) if resp.status() == reqwest::StatusCode::NOT_FOUND => {
                consecutive_errors = 0;
                on_progress(attempt);
                std::thread::sleep(delay);
            }
            Ok(resp) if resp.status().is_success() => {
                let parsed: serde_json::Value = resp.json()?;
                return Ok(parse_cursor_auth_tokens(&parsed));
            }
            Ok(_) | Err(_) => {
                consecutive_errors += 1;
                if consecutive_errors >= 3 {
                    return Ok(None);
                }
                std::thread::sleep(delay);
            }
        }
    }
    Ok(None)
}

fn auth_http_client() -> anyhow::Result<reqwest::blocking::Client> {
    static CLIENT: std::sync::OnceLock<reqwest::blocking::Client> = std::sync::OnceLock::new();
    if let Some(client) = CLIENT.get() {
        return Ok(client.clone());
    }
    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(10))
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .context("failed to build auth HTTP client")?;
    let _ = CLIENT.set(client.clone());
    Ok(client)
}

fn post_auth_endpoint(
    path: &str,
    bearer: &str,
    op_name: &str,
) -> anyhow::Result<Option<RefreshResponse>> {
    let url = format!(
        "{}/{}",
        config::cursor_base_url().trim_end_matches('/'),
        path.trim_start_matches('/')
    );
    let resp = auth_http_client()?
        .post(url)
        .header("content-type", "application/json")
        .bearer_auth(bearer)
        .body("{}")
        .send()?;
    let status = resp.status();
    if status.is_success() {
        let parsed: serde_json::Value = resp.json()?;
        return Ok(parse_cursor_auth_tokens(&parsed));
    }
    if status == reqwest::StatusCode::FORBIDDEN {
        if let Ok(body) = resp.json::<serde_json::Value>()
            && body.get("error").and_then(|e| e.as_str()) == Some("sign_in_policy_violation")
        {
            anyhow::bail!(
                "Sign-in on this device is restricted by your organization's device policy (sign_in_policy_violation)"
            );
        }
        return Ok(None);
    }
    if status == reqwest::StatusCode::UNAUTHORIZED || status == reqwest::StatusCode::NOT_FOUND {
        return Ok(None);
    }
    anyhow::bail!("{op_name} failed with HTTP {status}");
}

fn refresh_cursor_auth(refresh_token: &str) -> anyhow::Result<Option<RefreshResponse>> {
    post_auth_endpoint("auth/refresh", refresh_token, "Cursor auth refresh")
}

pub fn exchange_user_api_key(api_key: &str) -> anyhow::Result<Option<RefreshResponse>> {
    let api_key = api_key.trim();
    if api_key.is_empty() {
        return Ok(None);
    }
    post_auth_endpoint(
        "auth/exchange_user_api_key",
        api_key,
        "Cursor API key exchange",
    )
}

fn refresh_or_exchange(
    refresh_token: Option<&str>,
    api_key: Option<&str>,
) -> anyhow::Result<Option<RefreshResponse>> {
    let refresh_token = refresh_token.map(str::trim).filter(|t| !t.is_empty());
    let api_key = api_key.map(str::trim).filter(|k| !k.is_empty());

    if let Some(token) = refresh_token {
        match refresh_cursor_auth(token) {
            Ok(Some(res)) => return Ok(Some(res)),
            Ok(None) if api_key.is_none() => return Ok(None),
            Ok(None) => {}
            Err(err) => return Err(err),
        }
    }
    if let Some(key) = api_key {
        return exchange_user_api_key(key);
    }
    Ok(None)
}

fn parse_cursor_auth_tokens(parsed: &serde_json::Value) -> Option<RefreshResponse> {
    let access_token = parsed
        .get("accessToken")
        .or_else(|| parsed.get("access_token"))?
        .as_str()?
        .to_string();
    if access_token.is_empty() {
        return None;
    }
    // Refresh responses sometimes omit a rotated refresh token — keep empty and
    // let callers preserve the previous one.
    let refresh_token = parsed
        .get("refreshToken")
        .or_else(|| parsed.get("refresh_token"))
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    Some(RefreshResponse {
        access_token,
        refresh_token,
    })
}

fn resolve_next_refresh_token(
    refreshed: &RefreshResponse,
    existing_refresh: Option<&str>,
    has_api_key: bool,
) -> Option<String> {
    if has_api_key && refreshed.refresh_token == refreshed.access_token {
        return None;
    }
    if !refreshed.refresh_token.is_empty() {
        return Some(refreshed.refresh_token.clone());
    }
    if has_api_key {
        None
    } else {
        existing_refresh.map(str::to_string)
    }
}

fn env_cursor_token() -> Option<String> {
    env_cursor_token_from(|key| std::env::var(key).ok())
}

pub fn env_cursor_api_key() -> Option<String> {
    std::env::var("CCP_CURSOR_API_KEY")
        .or_else(|_| std::env::var("CURSOR_API_KEY"))
        .ok()
        .map(|k| k.trim().to_string())
        .filter(|k| !k.is_empty())
}

/// True when an env token or API key shadows the persistent store. A `cursor auth login`
/// hot-swap will not take effect for a running `serve` in that case.
pub fn env_cursor_token_present() -> bool {
    env_cursor_token().is_some() || env_cursor_api_key().is_some()
}

fn env_cursor_token_from(get: impl Fn(&str) -> Option<String>) -> Option<String> {
    get("CCP_CURSOR_AUTH_TOKEN")
        .filter(|token| !token.trim().is_empty())
        .or_else(|| get("CURSOR_AUTH_TOKEN").filter(|token| !token.trim().is_empty()))
}

static ENV_API_KEY_AUTH: std::sync::Mutex<Option<StoredCursorAuth>> = std::sync::Mutex::new(None);
static ENV_API_KEY_FLIGHT: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn cached_env_api_key_auth(
    api_key: &str,
    failed: Option<&str>,
) -> (Option<CursorAuth>, Option<String>) {
    let guard = ENV_API_KEY_AUTH.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(ref cached) = *guard
        && cached.api_key.as_deref() == Some(api_key)
    {
        if let Some(failed_tok) = failed {
            if cached.access_token != failed_tok {
                return (
                    Some(enrich(cached.clone(), "environment".to_string())),
                    None,
                );
            }
        } else if token_expiry_ms(&cached.access_token)
            .is_none_or(|exp| exp > now_ms() + REFRESH_EXPIRY_SKEW_MS)
        {
            return (
                Some(enrich(cached.clone(), "environment".to_string())),
                None,
            );
        }
        (None, cached.refresh_token.clone())
    } else {
        (None, None)
    }
}

pub fn load_env_cursor_auth() -> anyhow::Result<Option<CursorAuth>> {
    if let Some(token) = env_cursor_token() {
        return Ok(Some(enrich(
            StoredCursorAuth {
                access_token: token,
                refresh_token: None,
                api_key: None,
            },
            "environment".to_string(),
        )));
    }
    load_env_cursor_api_key_auth()
}

pub fn load_env_cursor_api_key_auth() -> anyhow::Result<Option<CursorAuth>> {
    let Some(api_key) = env_cursor_api_key() else {
        return Ok(None);
    };
    get_or_exchange_env_api_key(&api_key, None)
}

fn get_or_exchange_env_api_key(
    api_key: &str,
    failed_access_token: Option<&str>,
) -> anyhow::Result<Option<CursorAuth>> {
    let api_key = api_key.trim();
    if api_key.is_empty() {
        return Ok(None);
    }
    let failed = failed_access_token.map(str::trim).filter(|f| !f.is_empty());

    if let (Some(auth), _) = cached_env_api_key_auth(api_key, failed) {
        return Ok(Some(auth));
    }

    let _flight = ENV_API_KEY_FLIGHT.lock().unwrap_or_else(|e| e.into_inner());
    let (cached, existing_refresh) = cached_env_api_key_auth(api_key, failed);
    if let Some(auth) = cached {
        return Ok(Some(auth));
    }

    let exchanged = refresh_or_exchange(existing_refresh.as_deref(), Some(api_key))?
        .ok_or_else(|| {
            anyhow::anyhow!(
                "Cursor API key exchange rejected. Verify that CCP_CURSOR_API_KEY/CURSOR_API_KEY is valid."
            )
        })?;

    let next = StoredCursorAuth {
        access_token: exchanged.access_token.clone(),
        refresh_token: resolve_next_refresh_token(&exchanged, existing_refresh.as_deref(), true),
        api_key: Some(api_key.to_string()),
    };
    *ENV_API_KEY_AUTH.lock().unwrap_or_else(|e| e.into_inner()) = Some(next.clone());
    Ok(Some(enrich(next, "environment".to_string())))
}

fn enrich(stored: StoredCursorAuth, source: String) -> CursorAuth {
    let claims = parse_jwt_claims(&stored.access_token);
    CursorAuth {
        expires: token_expiry_ms(&stored.access_token),
        user_id: claims
            .as_ref()
            .and_then(|claims| claims.get("sub"))
            .and_then(|sub| sub.as_str())
            .map(str::to_string),
        email: claims
            .as_ref()
            .and_then(|claims| claims.get("email"))
            .and_then(|email| email.as_str())
            .map(str::to_string),
        source,
        access_token: stored.access_token,
        refresh_token: stored.refresh_token,
        api_key: stored.api_key,
    }
}

fn token_expiry_ms(token: &str) -> Option<u64> {
    parse_jwt_claims(token)?
        .get("exp")?
        .as_u64()
        .map(|exp| exp * 1000)
}

/// Stable, one-way identity for account-scoped runtime state.
///
/// Cursor rotates access JWTs for the same login. Keying cooldowns by the raw
/// bearer would therefore forget an active account limit after every refresh.
/// Prefer the stable JWT subject, then email for older tokens, and retain a
/// token-digest fallback for opaque credentials. Domain separators prevent the
/// same bytes in two different identity classes from colliding semantically.
pub(crate) fn cursor_account_digest(token: &str) -> String {
    let claims = parse_jwt_claims(token);
    let subject = claims
        .as_ref()
        .and_then(|claims| claims.get("sub"))
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let email = claims
        .as_ref()
        .and_then(|claims| claims.get("email"))
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_ascii_lowercase);

    let mut digest = Sha256::new();
    digest.update(b"claude-cursor-proxy:cursor-account:v1\0");
    if let Some(subject) = subject {
        digest.update(b"sub\0");
        digest.update(subject.as_bytes());
    } else if let Some(email) = email {
        digest.update(b"email\0");
        digest.update(email.as_bytes());
    } else {
        digest.update(b"token\0");
        digest.update(token.as_bytes());
    }
    format!("{:x}", digest.finalize())
}

/// Return the stable opaque id used by the account registry for a bearer.
/// Access tokens are never returned or logged; this helper is useful to
/// correlate the result of a login/refresh with a profile after Cursor rotates
/// the JWT.
pub fn cursor_account_id_for_token(token: &str) -> String {
    cursor_account_digest(token)
}

/// Return the access-token `type` claim used by Cursor's request routers.
/// Sand's InferenceService accepts the IDE/session JWT, while a browser/web
/// token can authenticate to website APIs but is rejected by the stream. The
/// value is exposed for diagnostics only; the bearer itself is never returned.
pub fn cursor_access_token_type(token: &str) -> Option<String> {
    parse_jwt_claims(token).and_then(|claims| {
        claims
            .get("type")
            .and_then(serde_json::Value::as_str)
            .map(str::to_string)
    })
}

/// Sand stream authentication requires a session-shaped JWT. Keep this as a
/// small pure predicate so status checks and request admission use identical
/// semantics without duplicating JWT parsing.
pub fn cursor_access_token_is_session(token: &str) -> bool {
    cursor_access_token_type(token)
        .as_deref()
        .is_some_and(|kind| kind.eq_ignore_ascii_case("session"))
}

/// Returns true if the credential is a browser/IDE session JWT suitable for Sand transport.
/// API key credentials and opaque CLI tokens authenticate via AgentService and do not support Sand.
pub fn cursor_auth_supports_sand(auth: &CursorAuth) -> bool {
    auth.api_key.is_none() && cursor_access_token_is_session(&auth.access_token)
}

fn parse_jwt_claims(token: &str) -> Option<serde_json::Value> {
    let mut parts = token.split('.');
    let _header = parts.next()?;
    let payload = parts.next()?;
    let decoded = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload)
        .or_else(|_| {
            let padded = format!("{payload}{}", "=".repeat((4 - payload.len() % 4) % 4));
            base64::engine::general_purpose::URL_SAFE.decode(padded)
        })
        .ok()?;
    serde_json::from_slice(&decoded).ok()
}

fn open_cursor_login_url(url: &str) -> anyhow::Result<()> {
    let status = if cfg!(target_os = "macos") {
        std::process::Command::new("open").arg(url).status()?
    } else if cfg!(target_os = "windows") {
        std::process::Command::new("cmd")
            .args(["/c", "start", "", url])
            .status()?
    } else {
        std::process::Command::new("xdg-open").arg(url).status()?
    };
    if !status.success() {
        anyhow::bail!("open command exited with {status}");
    }
    Ok(())
}

fn random_base64_url(len: usize) -> String {
    let mut bytes = vec![0u8; len];
    rand::thread_rng().fill_bytes(&mut bytes);
    base64_url(&bytes)
}

fn base64_url(bytes: &[u8]) -> String {
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
}

fn use_macos_keychain() -> bool {
    cfg!(target_os = "macos") && std::env::var_os("CCP_CONFIG_DIR").is_none()
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

pub(crate) fn format_unix_ms(ms: u64) -> String {
    let secs = (ms / 1000) as i64;
    match time::OffsetDateTime::from_unix_timestamp(secs) {
        Ok(ts) => ts
            .format(&time::format_description::well_known::Rfc3339)
            .unwrap_or_else(|_| ms.to_string()),
        Err(_) => ms.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::{AuthStorage, InMemoryAuthStore};
    use std::sync::{Arc, atomic::AtomicUsize};

    #[test]
    fn auth_uses_cursor_auth_token_env() {
        let token = env_cursor_token_from(|key| match key {
            "CURSOR_AUTH_TOKEN" => Some("tok_from_cursor".into()),
            _ => None,
        });
        assert_eq!(token.as_deref(), Some("tok_from_cursor"));
    }

    #[test]
    fn auth_prioritizes_ccp_env_over_cursor_env() {
        let token = env_cursor_token_from(|key| match key {
            "CCP_CURSOR_AUTH_TOKEN" => Some("tok_ccp".into()),
            "CURSOR_AUTH_TOKEN" => Some("tok_cursor".into()),
            _ => None,
        });
        assert_eq!(token.as_deref(), Some("tok_ccp"));
    }

    #[test]
    fn auth_returns_none_when_not_set() {
        assert!(env_cursor_token_from(|_| None).is_none());
    }

    #[test]
    fn stored_auth_uses_camel_case_fields() {
        let auth: StoredCursorAuth = serde_json::from_value(serde_json::json!({
            "accessToken": "access",
            "refreshToken": "refresh",
            "apiKey": "api"
        }))
        .unwrap();
        assert_eq!(auth.access_token, "access");
        assert_eq!(auth.refresh_token.as_deref(), Some("refresh"));

        let value = serde_json::to_value(auth).unwrap();
        assert_eq!(value["accessToken"], "access");
        assert_eq!(value["refreshToken"], "refresh");
        assert!(value.get("access_token").is_none());
    }

    #[test]
    fn stored_accounts_use_stable_registry_shape() {
        let value = serde_json::to_value(StoredCursorAccounts {
            active_id: Some("account-a".into()),
            accounts: vec![StoredCursorAccount {
                id: "account-a".into(),
                label: Some("work".into()),
                auth: StoredCursorAuth {
                    access_token: "access".into(),
                    refresh_token: Some("refresh".into()),
                    api_key: None,
                },
            }],
        })
        .unwrap();
        assert_eq!(value["activeId"], "account-a");
        assert_eq!(value["accounts"][0]["id"], "account-a");
        assert_eq!(value["accounts"][0]["auth"]["accessToken"], "access");
        assert!(value["accounts"][0]["auth"].get("access_token").is_none());
    }

    #[test]
    fn account_profile_display_name_never_treats_email_as_name() {
        let auth = CursorAuth {
            access_token: "token".into(),
            refresh_token: None,
            api_key: None,
            expires: None,
            user_id: None,
            email: Some("mail@example.com".into()),
            source: "test".into(),
        };
        let mut profile = CursorAccountProfile {
            id: "account-id".into(),
            label: Some("Work".into()),
            auth: auth.clone(),
            active: false,
        };
        assert_eq!(profile.display_name(), "Work");
        profile.label = Some("mail@example.com".into());
        assert_eq!(profile.display_name(), "account-id");
        profile.label = None;
        assert_eq!(profile.display_name(), "account-id");
    }

    #[test]
    fn account_usage_refresh_leaves_fresh_profile_untouched() {
        let auth = enrich(
            StoredCursorAuth {
                access_token: test_jwt(
                    4_102_444_800,
                    Some("usage-user"),
                    Some("usage@example.com"),
                ),
                refresh_token: Some("refresh-token".into()),
                api_key: None,
            },
            "accounts.json".into(),
        );
        let profile = CursorAccountProfile {
            id: cursor_account_digest(&auth.access_token),
            label: Some("usage".into()),
            auth: auth.clone(),
            active: false,
        };

        let refreshed = refresh_cursor_account_for_usage(&profile).unwrap();
        assert_eq!(refreshed.access_token, auth.access_token);
        assert_eq!(refreshed.refresh_token, auth.refresh_token);
    }

    #[test]
    fn account_usage_refresh_does_not_rotate_environment_credentials() {
        let auth = enrich(
            StoredCursorAuth {
                access_token: test_jwt(1, Some("env-user"), Some("env@example.com")),
                refresh_token: None,
                api_key: None,
            },
            "environment".into(),
        );
        let profile = CursorAccountProfile {
            id: cursor_account_digest(&auth.access_token),
            label: None,
            auth: auth.clone(),
            active: true,
        };

        let refreshed = refresh_cursor_account_for_usage(&profile).unwrap();
        assert_eq!(refreshed, auth);
    }

    #[test]
    fn cursor_token_store_enriches_jwt_claims() {
        let store = CursorTokenStore::new(InMemoryAuthStore::new());
        let auth = store
            .save_auth(StoredCursorAuth {
                access_token: test_jwt(4_102_444_800, Some("user_1"), Some("me@example.com")),
                refresh_token: Some("refresh".into()),
                api_key: None,
            })
            .unwrap();

        assert_eq!(auth.user_id.as_deref(), Some("user_1"));
        assert_eq!(auth.email.as_deref(), Some("me@example.com"));
        assert_eq!(auth.expires, Some(4_102_444_800_000));
    }

    #[test]
    fn registry_sync_falls_back_to_raw_auth_after_refresh_load_error() {
        // Simulate an expired credential whose refresh attempt failed. The
        // second raw read must still migrate both the access and refresh token.
        let raw = StoredCursorAuth {
            access_token: test_jwt(1, Some("legacy-user"), Some("legacy@example.com")),
            refresh_token: Some("legacy-refresh".to_string()),
            api_key: Some("legacy-api".to_string()),
        };
        let store = CursorTokenStore::new(FailFirstLoadStore {
            value: raw.clone(),
            loads: Arc::new(AtomicUsize::new(0)),
        });

        let recovered = load_store_auth_for_registry(&store).expect("raw credential fallback");
        assert_eq!(recovered.access_token, raw.access_token);
        assert_eq!(recovered.refresh_token, raw.refresh_token);
        assert_eq!(recovered.api_key, raw.api_key);
        assert_eq!(recovered.email.as_deref(), Some("legacy@example.com"));
    }

    #[test]
    fn account_digest_survives_jwt_rotation_and_isolates_accounts() {
        let first = test_jwt(4_102_444_800, Some("user_1"), Some("old@example.com"));
        let rotated = test_jwt(4_102_444_900, Some("user_1"), Some("new@example.com"));
        let other = test_jwt(4_102_444_900, Some("user_2"), Some("old@example.com"));

        assert_eq!(
            cursor_account_digest(&first),
            cursor_account_digest(&rotated),
            "a refreshed JWT for the same subject must retain account cooldowns"
        );
        assert_ne!(cursor_account_digest(&first), cursor_account_digest(&other));
    }

    #[test]
    fn account_digest_uses_normalized_email_then_opaque_token_fallback() {
        let upper = test_jwt(4_102_444_800, None, Some(" Person@Example.COM "));
        let lower = test_jwt(4_102_444_900, None, Some("person@example.com"));
        assert_eq!(cursor_account_digest(&upper), cursor_account_digest(&lower));
        assert_ne!(
            cursor_account_digest("opaque-token-a"),
            cursor_account_digest("opaque-token-b")
        );
    }

    #[test]
    fn registry_refresh_updates_active_account_and_preserves_id() {
        let old = test_jwt(4_102_444_800, Some("user_1"), Some("old@example.com"));
        let next = test_jwt(4_102_444_900, Some("user_1"), Some("new@example.com"));
        let mut stored = StoredCursorAccounts {
            active_id: Some("stable-account".to_string()),
            accounts: vec![StoredCursorAccount {
                id: "stable-account".to_string(),
                label: Some("work".to_string()),
                auth: StoredCursorAuth {
                    access_token: old.clone(),
                    refresh_token: Some("refresh-old".to_string()),
                    api_key: None,
                },
            }],
        };
        let changed = sync_registry_account_credentials(
            &mut stored,
            &old,
            &StoredCursorAuth {
                access_token: next.clone(),
                refresh_token: Some("refresh-new".to_string()),
                api_key: None,
            },
        );
        assert!(changed);
        assert_eq!(stored.active_id.as_deref(), Some("stable-account"));
        assert_eq!(stored.accounts[0].auth.access_token, next);
        assert_eq!(stored.accounts[0].label.as_deref(), Some("work"));
    }

    #[test]
    fn registry_refresh_rejects_identity_change() {
        let old = test_jwt(4_102_444_800, Some("user_1"), Some("old@example.com"));
        let other = test_jwt(4_102_444_900, Some("user_2"), Some("other@example.com"));
        let mut stored = StoredCursorAccounts {
            active_id: Some(cursor_account_digest(&old)),
            accounts: vec![StoredCursorAccount {
                id: cursor_account_digest(&old),
                label: None,
                auth: StoredCursorAuth {
                    access_token: old.clone(),
                    refresh_token: Some("refresh-old".to_string()),
                    api_key: None,
                },
            }],
        };
        assert!(!sync_registry_account_credentials(
            &mut stored,
            &old,
            &StoredCursorAuth {
                access_token: other,
                refresh_token: Some("refresh-other".to_string()),
                api_key: None,
            },
        ));
        assert_eq!(stored.accounts[0].auth.access_token, old);
    }

    #[test]
    fn create_login_matches_cursor_deep_control_shape() {
        let login = create_cursor_login();
        assert!(
            login
                .login_url
                .starts_with("https://cursor.com/loginDeepControl?challenge=")
        );
        assert!(login.login_url.contains("&uuid="));
        assert!(login.login_url.contains("&mode=login&redirectTarget=cli"));
        assert!(!login.verifier.contains('='));
    }

    #[test]
    fn desktop_state_hex_decoder_handles_text_and_invalid_rows() {
        assert_eq!(
            decode_hex_text("636163686564456d61696c"),
            Some("cachedEmail".into())
        );
        assert_eq!(decode_hex_text("746f6b3a656e"), Some("tok:en".into()));
        assert!(decode_hex_text("0").is_none());
        assert!(decode_hex_text("zz").is_none());
    }

    fn test_jwt(exp: u64, sub: Option<&str>, email: Option<&str>) -> String {
        let mut payload = serde_json::json!({ "exp": exp });
        if let Some(sub) = sub {
            payload["sub"] = serde_json::Value::String(sub.to_string());
        }
        if let Some(email) = email {
            payload["email"] = serde_json::Value::String(email.to_string());
        }
        let header = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(br#"{"alg":"none","typ":"JWT"}"#);
        let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(serde_json::to_vec(&payload).unwrap());
        format!("{header}.{payload}.sig")
    }

    #[derive(Clone)]
    struct FailFirstLoadStore {
        value: StoredCursorAuth,
        loads: Arc<AtomicUsize>,
    }

    impl AuthStorage<StoredCursorAuth> for FailFirstLoadStore {
        fn load(&self) -> anyhow::Result<Option<StoredCursorAuth>> {
            if self.loads.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                anyhow::bail!("simulated refresh load failure");
            }
            Ok(Some(self.value.clone()))
        }

        fn save(&self, _value: StoredCursorAuth) -> anyhow::Result<()> {
            Ok(())
        }

        fn clear(&self) -> anyhow::Result<()> {
            Ok(())
        }

        fn path(&self) -> String {
            "test-auth".to_string()
        }
    }

    static TEST_ENV_MUTEX: std::sync::Mutex<()> = std::sync::Mutex::new(());

    struct ScopedEnvVar {
        key: &'static str,
        prev: Option<String>,
    }

    impl ScopedEnvVar {
        fn set(key: &'static str, val: &str) -> Self {
            let prev = std::env::var(key).ok();
            // SAFETY: callers hold TEST_ENV_MUTEX and join any worker threads before dropping this guard.
            unsafe {
                std::env::set_var(key, val);
            }
            Self { key, prev }
        }
    }

    impl Drop for ScopedEnvVar {
        fn drop(&mut self) {
            // SAFETY: callers hold TEST_ENV_MUTEX and join any worker threads before dropping this guard.
            unsafe {
                if let Some(ref val) = self.prev {
                    std::env::set_var(self.key, val);
                } else {
                    std::env::remove_var(self.key);
                }
            }
        }
    }

    fn spawn_mock_server(
        responses: Vec<(u16, String)>,
    ) -> (
        String,
        std::sync::Arc<std::sync::Mutex<Vec<String>>>,
        std::thread::JoinHandle<()>,
    ) {
        let server = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = server.local_addr().unwrap();
        let recorded = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let recorded_clone = std::sync::Arc::clone(&recorded);
        let handle = std::thread::spawn(move || {
            use std::io::{Read, Write};
            for (status, body) in responses {
                let (mut socket, _) = server.accept().unwrap();
                let mut buf = [0u8; 4096];
                let n = socket.read(&mut buf).unwrap_or(0);
                recorded_clone
                    .lock()
                    .unwrap()
                    .push(String::from_utf8_lossy(&buf[..n]).into_owned());
                let resp = format!(
                    "HTTP/1.1 {status} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = socket.write_all(resp.as_bytes());
            }
        });
        (format!("http://{addr}"), recorded, handle)
    }

    fn token_json(jwt: &str, refresh: &str) -> String {
        format!(r#"{{"accessToken":"{jwt}","refreshToken":"{refresh}"}}"#)
    }

    #[test]
    fn exchange_user_api_key_status_handling() {
        let _test_lock = TEST_ENV_MUTEX.lock().unwrap();
        let access_jwt = test_jwt(4_102_444_800, Some("user_sk"), Some("user@sk.com"));
        let (base_url, requests, handle) = spawn_mock_server(vec![
            (200, token_json(&access_jwt, "ref-from-exchange")),
            (401, String::new()),
            (403, String::new()),
            (
                403,
                r#"{"error":"sign_in_policy_violation","message":"Sign-in policy violation"}"#
                    .into(),
            ),
            (429, "too many requests".into()),
            (500, "internal error".into()),
        ]);
        let _guard = ScopedEnvVar::set("CCP_CURSOR_BASE_URL", &base_url);

        assert!(exchange_user_api_key("").unwrap().is_none());
        assert!(exchange_user_api_key("   ").unwrap().is_none());

        let res = exchange_user_api_key("crsr_key_200").unwrap().unwrap();
        assert_eq!(res.access_token, access_jwt);
        assert_eq!(res.refresh_token, "ref-from-exchange");

        assert!(exchange_user_api_key("crsr_key_401").unwrap().is_none());
        assert!(exchange_user_api_key("crsr_key_403").unwrap().is_none());

        let err = exchange_user_api_key("crsr_key_policy").unwrap_err();
        assert!(err.to_string().contains("sign_in_policy_violation"));

        assert!(exchange_user_api_key("crsr_key_429").is_err());
        assert!(exchange_user_api_key("crsr_key_500").is_err());

        handle.join().unwrap();
        let seen = requests.lock().unwrap();
        assert_eq!(seen.len(), 6);
        assert!(seen[0].starts_with("POST /auth/exchange_user_api_key "));
        assert!(
            seen[0]
                .to_ascii_lowercase()
                .contains("authorization: bearer crsr_key_200")
        );
    }

    #[test]
    fn refresh_or_exchange_semantics() {
        let _test_lock = TEST_ENV_MUTEX.lock().unwrap();
        assert!(refresh_or_exchange(None, None).unwrap().is_none());
        assert!(
            refresh_or_exchange(Some("  "), Some("  "))
                .unwrap()
                .is_none()
        );

        let access_jwt = test_jwt(
            4_102_444_800,
            Some("user_healed"),
            Some("healed@example.com"),
        );

        for (refresh, status) in [
            (Some("stale-401"), Some(401)),
            (Some("stale-404"), Some(404)),
            (None, None),
        ] {
            let mut responses = Vec::new();
            if let Some(s) = status {
                responses.push((s, String::new()));
            }
            responses.push((200, token_json(&access_jwt, "ref-healed")));
            let (base_url, requests, handle) = spawn_mock_server(responses);
            let _guard = ScopedEnvVar::set("CCP_CURSOR_BASE_URL", &base_url);

            let healed = refresh_or_exchange(refresh, Some("crsr_healing_key"))
                .unwrap()
                .unwrap();
            assert_eq!(healed.access_token, access_jwt);
            assert_eq!(healed.refresh_token, "ref-healed");
            handle.join().unwrap();
            let seen = requests.lock().unwrap();
            if let Some(tok) = refresh {
                assert!(seen[0].starts_with("POST /auth/refresh "));
                assert!(
                    seen[0]
                        .to_ascii_lowercase()
                        .contains(&format!("authorization: bearer {tok}"))
                );
                assert!(seen[1].starts_with("POST /auth/exchange_user_api_key "));
                assert!(
                    seen[1]
                        .to_ascii_lowercase()
                        .contains("authorization: bearer crsr_healing_key")
                );
            } else {
                assert!(seen[0].starts_with("POST /auth/exchange_user_api_key "));
            }
        }

        for status in [429, 500] {
            let (base_url, requests, handle) =
                spawn_mock_server(vec![(status, format!("status {status}"))]);
            let _guard = ScopedEnvVar::set("CCP_CURSOR_BASE_URL", &base_url);

            let err = refresh_or_exchange(Some("valid-refresh"), Some("crsr_fallback_key"))
                .expect_err("transient error must propagate immediately");
            assert!(err.to_string().contains(&status.to_string()));
            handle.join().unwrap();
            assert_eq!(requests.lock().unwrap().len(), 1);
        }
    }

    #[test]
    fn env_api_key_lifecycle_caching_and_isolation() {
        let _test_lock = TEST_ENV_MUTEX.lock().unwrap();
        *ENV_API_KEY_AUTH.lock().unwrap() = None;
        let jwt_first = test_jwt(4_102_444_800, Some("user_env"), Some("env@example.com"));
        let jwt_second = test_jwt(4_102_445_800, Some("user_env"), Some("env@example.com"));
        let jwt_other = test_jwt(4_102_446_800, Some("user_other"), Some("other@example.com"));

        let (base_url, requests, handle) = spawn_mock_server(vec![
            (200, token_json(&jwt_first, "ref-env")),
            (401, String::new()),
            (200, token_json(&jwt_second, "ref-env-2")),
            (200, token_json(&jwt_other, "ref-env-3")),
        ]);

        let _guard_url = ScopedEnvVar::set("CCP_CURSOR_BASE_URL", &base_url);
        let _guard_key = ScopedEnvVar::set("CCP_CURSOR_API_KEY", "crsr_env_test_key");

        assert!(get_or_exchange_env_api_key("   ", None).unwrap().is_none());

        let auth1 = load_env_cursor_api_key_auth().unwrap().unwrap();
        assert_eq!(auth1.access_token, jwt_first);
        assert_eq!(auth1.email.as_deref(), Some("env@example.com"));

        let auth2 = load_env_cursor_api_key_auth().unwrap().unwrap();
        assert_eq!(auth2.access_token, jwt_first);

        let auth3 = get_or_exchange_env_api_key("crsr_env_test_key", Some(&jwt_first))
            .unwrap()
            .unwrap();
        assert_eq!(auth3.access_token, jwt_second);

        let auth4 = get_or_exchange_env_api_key("crsr_env_other_key", None)
            .unwrap()
            .unwrap();
        assert_eq!(auth4.access_token, jwt_other);
        assert_eq!(auth4.refresh_token.as_deref(), Some("ref-env-3"));

        handle.join().unwrap();
        let seen = requests.lock().unwrap();
        assert_eq!(seen.len(), 4);
        assert!(seen[0].starts_with("POST /auth/exchange_user_api_key "));
        assert!(seen[1].starts_with("POST /auth/refresh "));
        assert!(seen[2].starts_with("POST /auth/exchange_user_api_key "));
        assert!(seen[3].starts_with("POST /auth/exchange_user_api_key "));
    }

    #[test]
    fn force_refresh_drops_echoed_refresh_token_for_api_key_accounts() {
        let _test_lock = TEST_ENV_MUTEX.lock().unwrap();
        let old_jwt = test_jwt(4_102_444_800, Some("user_api"), Some("api@example.com"));
        let new_jwt = test_jwt(4_102_445_800, Some("user_api"), Some("api@example.com"));
        let (base_url, requests, handle) =
            spawn_mock_server(vec![(200, token_json(&new_jwt, &new_jwt))]);
        let _guard_url = ScopedEnvVar::set("CCP_CURSOR_BASE_URL", &base_url);

        let storage = InMemoryAuthStore::new();
        storage
            .save(StoredCursorAuth {
                access_token: old_jwt.clone(),
                refresh_token: None,
                api_key: Some("crsr_force_key".into()),
            })
            .unwrap();
        let store = CursorTokenStore::new(storage);
        let refreshed = store.force_refresh(Some(&old_jwt)).unwrap().unwrap();
        assert_eq!(refreshed.access_token, new_jwt);
        assert!(refreshed.refresh_token.is_none());
        let saved = store.load_stored_auth().unwrap().unwrap();
        assert!(saved.refresh_token.is_none());
        assert_eq!(saved.api_key.as_deref(), Some("crsr_force_key"));

        handle.join().unwrap();
        let seen = requests.lock().unwrap();
        assert_eq!(seen.len(), 1);
        assert!(seen[0].starts_with("POST /auth/exchange_user_api_key "));
    }

    #[test]
    fn env_api_key_single_flight_deduplicates_concurrent_exchanges() {
        let _test_lock = TEST_ENV_MUTEX.lock().unwrap();
        *ENV_API_KEY_AUTH.lock().unwrap() = None;
        let jwt = test_jwt(4_102_444_800, Some("user_sf"), Some("sf@example.com"));
        let (base_url, requests, handle) =
            spawn_mock_server(vec![(200, token_json(&jwt, "ref-sf"))]);
        let _guard_url = ScopedEnvVar::set("CCP_CURSOR_BASE_URL", &base_url);

        let threads: Vec<_> = (0..6)
            .map(|_| {
                std::thread::spawn(|| {
                    get_or_exchange_env_api_key("crsr_concurrent_key", None)
                        .unwrap()
                        .unwrap()
                        .access_token
                })
            })
            .collect();
        for t in threads {
            assert_eq!(t.join().unwrap(), jwt);
        }
        handle.join().unwrap();
        assert_eq!(requests.lock().unwrap().len(), 1);
    }

    #[test]
    fn cursor_auth_supports_sand_rejects_api_key_credentials() {
        let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(
            serde_json::json!({
                "sub": "user_sand",
                "exp": 4_102_444_800_i64,
                "type": "session"
            })
            .to_string(),
        );
        let session_jwt = format!("header.{payload}.sig");
        let oauth_auth = enrich(
            StoredCursorAuth {
                access_token: session_jwt.clone(),
                refresh_token: Some("ref".into()),
                api_key: None,
            },
            "test".into(),
        );
        let api_key_auth = enrich(
            StoredCursorAuth {
                access_token: session_jwt,
                refresh_token: None,
                api_key: Some("crsr_test".into()),
            },
            "test".into(),
        );
        assert!(cursor_auth_supports_sand(&oauth_auth));
        assert!(!cursor_auth_supports_sand(&api_key_auth));
    }
}
