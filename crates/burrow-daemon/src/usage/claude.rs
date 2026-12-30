//! The Claude usage source: the credentials file, the macOS Keychain item,
//! and Pi's `anthropic` OAuth login, read through the OAuth usage and
//! profile endpoints.

use std::collections::{HashMap, VecDeque};
use std::io::Read;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use burrow_protocol::usage::{
    ProviderUsageBalance, ProviderUsageBalanceUnit, ProviderUsageDetail, ProviderUsageTone,
    ProviderUsageWindow, UnavailableReportData, UsageEntryReport, UsageProblem,
};
use serde_json::{Value, json};

use super::{
    Account, EnvOverrides, Login, RegistryInner, Route, Scope, base_url, env_nonempty_scoped,
    env_value_scoped, home_dir_scoped, pi_auth_path_scoped, sha256_hex, tone_from_used,
};

pub(super) const SOURCE_ID: &str = "claude";
pub(super) const SOURCE_LABEL: &str = "Claude";
pub(super) const PROVIDERS: &[&str] = &["claude", "pi"];

const DEFAULT_BASE: &str = "https://api.anthropic.com";
const OAUTH_BETA: &str = "oauth-2025-04-20";
const KEYCHAIN_SERVICE: &str = "Claude Code-credentials";
const KEYCHAIN_TIMEOUT: Duration = Duration::from_secs(2);
const PROFILE_TTL_MS: i64 = 24 * 60 * 60 * 1000;
const PROFILE_CACHE_LIMIT: usize = 128;
const MAX_WAIT_MS: i64 = 60 * 60 * 1000;
const WAIT_FLOORS_MINUTES: [i64; 4] = [5, 15, 30, 60];

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SourceRoute {
    File {
        path: String,
        account_key: Option<String>,
    },
    Keychain {
        service: String,
        account: String,
        account_key: Option<String>,
    },
    Pi {
        path: String,
        account_key: Option<String>,
    },
}

impl SourceRoute {
    fn with_account_key(&self, account_key: Option<String>) -> Self {
        match self {
            Self::File { path, .. } => Self::File {
                path: path.clone(),
                account_key,
            },
            Self::Keychain {
                service, account, ..
            } => Self::Keychain {
                service: service.clone(),
                account: account.clone(),
                account_key,
            },
            Self::Pi { path, .. } => Self::Pi {
                path: path.clone(),
                account_key,
            },
        }
    }

    fn account_key(&self) -> Option<&str> {
        match self {
            Self::File { account_key, .. }
            | Self::Keychain { account_key, .. }
            | Self::Pi { account_key, .. } => account_key.as_deref(),
        }
    }

    fn refreshed_by(&self) -> &'static str {
        match self {
            Self::Pi { .. } => "pi",
            Self::File { .. } | Self::Keychain { .. } => "claude",
        }
    }

    fn harness(&self) -> &'static str {
        match self {
            Self::Pi { .. } => "Pi",
            Self::File { .. } | Self::Keychain { .. } => "Claude",
        }
    }

    fn provider(&self) -> &'static str {
        match self {
            Self::Pi { .. } => "pi",
            Self::File { .. } | Self::Keychain { .. } => "claude",
        }
    }

    fn sorted_locator(&self) -> String {
        let value = match self {
            Self::File { path, .. } => json!({"store": "claude", "path": path}),
            Self::Keychain {
                service, account, ..
            } => {
                json!({"store": "keychain", "service": service, "account": account})
            }
            Self::Pi { path, .. } => json!({"store": "pi", "path": path}),
        };
        serde_json::to_string(&value).unwrap_or_default()
    }

    /// The locator in the property order Paseo builds it, for fallback
    /// account keys that are hashes of the JavaScript object's JSON.
    fn ordered_locator(&self) -> String {
        let quote = |value: &str| serde_json::to_string(value).unwrap_or_default();
        match self {
            Self::File { path, .. } => {
                format!("{{\"store\":\"claude\",\"path\":{}}}", quote(path))
            }
            Self::Keychain {
                service, account, ..
            } => format!(
                "{{\"store\":\"keychain\",\"service\":{},\"account\":{}}}",
                quote(service),
                quote(account)
            ),
            Self::Pi { path, .. } => {
                format!("{{\"store\":\"pi\",\"path\":{}}}", quote(path))
            }
        }
    }

    fn login_key(&self) -> String {
        sha256_hex(&self.sorted_locator())
    }
}

#[derive(Debug, Clone)]
struct Oauth {
    access_token: String,
    expires_at: Option<i64>,
    subscription_type: Option<String>,
    rate_limit_tier: Option<String>,
    account_uuid: Option<String>,
    organization_uuid: Option<String>,
}

#[derive(Debug, Clone)]
struct Credentials {
    oauth: Oauth,
}

#[derive(Debug, Clone)]
struct Identity {
    key: String,
    label: Option<String>,
    plan: Option<String>,
}

#[derive(Debug, Clone)]
struct ProfileCacheEntry {
    at_ms: i64,
    result: Result<Identity, u16>,
}

#[derive(Debug, Clone)]
struct Wait {
    until_ms: i64,
    strikes: u32,
}

#[derive(Default)]
pub(crate) struct Runtime {
    waits: HashMap<String, Wait>,
    profile_cache: HashMap<String, ProfileCacheEntry>,
    profile_order: VecDeque<String>,
    known: HashMap<String, Identity>,
}

fn claude_config_dir(overrides: Option<&EnvOverrides>) -> PathBuf {
    env_nonempty_scoped("CLAUDE_CONFIG_DIR", overrides)
        .map(PathBuf::from)
        .unwrap_or_else(|| home_dir_scoped(overrides).join(".claude"))
}

fn number_value(value: &Value) -> Option<f64> {
    match value {
        Value::Number(number) => number.as_f64().filter(|value| value.is_finite()),
        Value::String(text) => text
            .trim()
            .parse::<f64>()
            .ok()
            .filter(|value| value.is_finite()),
        _ => None,
    }
}

fn read_file_credentials(path: &str) -> Option<Credentials> {
    let text = std::fs::read_to_string(path).ok()?;
    let value: Value = serde_json::from_str(&text).ok()?;
    parse_credentials(&value)
}

fn parse_credentials(value: &Value) -> Option<Credentials> {
    let oauth = value.get("claudeAiOauth")?.as_object()?;
    let access_token = oauth
        .get("accessToken")
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())?
        .to_string();
    let expires_at = oauth
        .get("expiresAt")
        .and_then(number_value)
        .map(|value| value as i64);
    let optional_string = |key: &str| {
        oauth
            .get(key)
            .and_then(Value::as_str)
            .map(str::to_string)
            .filter(|value| !value.is_empty())
    };
    Some(Credentials {
        oauth: Oauth {
            access_token,
            expires_at,
            subscription_type: optional_string("subscriptionType"),
            rate_limit_tier: optional_string("rateLimitTier"),
            account_uuid: optional_string("accountUuid"),
            organization_uuid: optional_string("organizationUuid"),
        },
    })
}

fn read_pi_credentials(path: &str) -> Option<Credentials> {
    let text = std::fs::read_to_string(path).ok()?;
    let value: Value = serde_json::from_str(&text).ok()?;
    let record = value.as_object()?;
    let entry = record.get("anthropic")?.as_object()?;
    if entry.get("type").and_then(Value::as_str) != Some("oauth") {
        return None;
    }
    let access_token = entry
        .get("access")
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())?
        .to_string();
    let expires_at = entry
        .get("expires")
        .and_then(number_value)
        .map(|value| value as i64);
    let account_uuid = entry
        .get("accountId")
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .map(str::to_string);
    Some(Credentials {
        oauth: Oauth {
            access_token,
            expires_at,
            subscription_type: None,
            rate_limit_tier: None,
            account_uuid,
            organization_uuid: None,
        },
    })
}

fn read_keychain_credentials(service: &str, account: &str) -> Option<Credentials> {
    if !cfg!(target_os = "macos") {
        return None;
    }
    let lookups = [
        vec!["find-generic-password", "-a", account, "-w", "-s", service],
        vec!["find-generic-password", "-w", "-s", service],
    ];
    for args in lookups {
        let Some(raw) = run_security(&args) else {
            continue;
        };
        let Ok(parsed) = serde_json::from_str::<Value>(&raw) else {
            continue;
        };
        if let Some(credentials) = parse_credentials(&parsed)
            && !credentials.oauth.access_token.is_empty()
        {
            return Some(credentials);
        }
    }
    None
}

fn run_security(args: &[&str]) -> Option<String> {
    let mut child = Command::new("security")
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .ok()?;
    // Drain stdout on its own thread: a child that fills the pipe would block
    // before exiting, leaving the timeout loop waiting on a process that
    // cannot finish.
    let mut stdout = child.stdout.take()?;
    let reader = std::thread::spawn(move || {
        let mut text = String::new();
        let _ = stdout.read_to_string(&mut text);
        text
    });
    let started = Instant::now();
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break Some(status),
            Ok(None) if started.elapsed() < KEYCHAIN_TIMEOUT => {
                std::thread::sleep(Duration::from_millis(10));
            }
            _ => {
                let _ = child.kill();
                let _ = child.wait();
                break None;
            }
        }
    };
    let text = reader.join().unwrap_or_default();
    let status = status?;
    if !status.success() {
        return None;
    }
    let trimmed = text.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_string())
}

fn claude_keychain_account(user: Option<&str>) -> String {
    let user = user.unwrap_or_default();
    let valid = !user.is_empty()
        && user
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'));
    if valid {
        user.to_string()
    } else {
        "claude-code-user".into()
    }
}

fn keychain_service_for(secure_storage_dir: Option<&str>, config_dir: Option<&str>) -> String {
    use unicode_normalization::UnicodeNormalization;
    let dir = match secure_storage_dir {
        Some(value) => Some(value),
        None => config_dir,
    };
    let suffix = match dir {
        Some(value) if !value.is_empty() => {
            let normalized: String = value.nfc().collect();
            format!("-{}", &sha256_hex(&normalized)[..8])
        }
        _ => String::new(),
    };
    format!("{KEYCHAIN_SERVICE}{suffix}")
}

fn claude_keychain_route(overrides: Option<&EnvOverrides>) -> (String, String) {
    let secure_storage = env_value_scoped("CLAUDE_SECURESTORAGE_CONFIG_DIR", overrides);
    let config_dir = env_value_scoped("CLAUDE_CONFIG_DIR", overrides);
    let service = keychain_service_for(secure_storage.as_deref(), config_dir.as_deref());
    let user = env_value_scoped("USER", overrides);
    let account = claude_keychain_account(user.as_deref());
    (service, account)
}

fn claude_route(overrides: Option<&EnvOverrides>) -> SourceRoute {
    if cfg!(target_os = "macos") {
        let (service, account) = claude_keychain_route(overrides);
        if read_keychain_credentials(&service, &account).is_some() {
            return SourceRoute::Keychain {
                service,
                account,
                account_key: None,
            };
        }
    }
    SourceRoute::File {
        path: claude_config_dir(overrides)
            .join(".credentials.json")
            .to_string_lossy()
            .into_owned(),
        account_key: None,
    }
}

fn truthy(value: Option<&str>) -> bool {
    value.is_some_and(|value| {
        value == "1" || value.eq_ignore_ascii_case("true") || value.eq_ignore_ascii_case("yes")
    })
}

fn should_suppress_local_claude_auth(overrides: Option<&EnvOverrides>) -> bool {
    let nonempty = |key: &str| env_nonempty_scoped(key, overrides).is_some();
    if nonempty("CLAUDE_CODE_OAUTH_TOKEN")
        || nonempty("ANTHROPIC_API_KEY")
        || nonempty("ANTHROPIC_AUTH_TOKEN")
    {
        return true;
    }
    let base_url = env_nonempty_scoped("ANTHROPIC_BASE_URL", overrides);
    let foreign = base_url
        .is_some_and(|base| base.trim().trim_end_matches('/').to_ascii_lowercase() != DEFAULT_BASE);
    truthy(env_value_scoped("CLAUDE_CODE_USE_BEDROCK", overrides).as_deref())
        || truthy(env_value_scoped("CLAUDE_CODE_USE_VERTEX", overrides).as_deref())
        || truthy(env_value_scoped("CLAUDE_CODE_USE_FOUNDRY", overrides).as_deref())
        || foreign
}

fn read_route_credentials(route: &SourceRoute) -> Option<Credentials> {
    match route {
        SourceRoute::File { path, .. } => read_file_credentials(path),
        SourceRoute::Keychain {
            service, account, ..
        } => read_keychain_credentials(service, account),
        SourceRoute::Pi { path, .. } => read_pi_credentials(path),
    }
}

// --- rate-limit backoff -----------------------------------------------------

fn retry_after_ms(header: Option<&str>, now_ms: i64) -> i64 {
    let Some(header) = header else { return 0 };
    if let Ok(seconds) = header.trim().parse::<f64>()
        && seconds.is_finite()
    {
        return (seconds.max(0.0) * 1000.0) as i64;
    }
    match httpdate::parse_http_date(header.trim()) {
        Ok(at) => {
            let at_ms = at
                .duration_since(std::time::UNIX_EPOCH)
                .map(|duration| duration.as_millis() as i64)
                .unwrap_or(0);
            (at_ms - now_ms).max(0)
        }
        Err(_) => 0,
    }
}

fn random_unit() -> f64 {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.subsec_nanos())
        .unwrap_or(0);
    f64::from(nanos % 1_000_000) / 1_000_000.0
}

fn record_rate_limit(
    runtime: &mut Runtime,
    login: &str,
    retry_after: Option<&str>,
    now_ms: i64,
) -> i64 {
    let strikes = (runtime.waits.get(login).map_or(0, |wait| wait.strikes) + 1)
        .min(WAIT_FLOORS_MINUTES.len() as u32);
    let floor = WAIT_FLOORS_MINUTES[(strikes - 1) as usize] * 60_000;
    let base_wait = MAX_WAIT_MS.min(floor.max(retry_after_ms(retry_after, now_ms)));
    let jitter = ((base_wait as f64 * 0.2).min(2.0 * 60_000.0) * random_unit()).round() as i64;
    let until_ms = now_ms + MAX_WAIT_MS.min(base_wait + jitter);
    runtime
        .waits
        .insert(login.to_string(), Wait { until_ms, strikes });
    until_ms
}

fn active_wait(runtime: &Runtime, login: &str, now_ms: i64) -> Option<i64> {
    runtime
        .waits
        .get(login)
        .filter(|wait| wait.until_ms > now_ms)
        .map(|wait| wait.until_ms)
}

fn decay_rate_limit(runtime: &mut Runtime, login: &str) {
    let Some(wait) = runtime.waits.get(login).cloned() else {
        return;
    };
    if wait.strikes <= 1 {
        runtime.waits.remove(login);
    } else {
        runtime.waits.insert(
            login.to_string(),
            Wait {
                until_ms: 0,
                strikes: wait.strikes - 1,
            },
        );
    }
}

// --- profile identity and plan ----------------------------------------------

fn capitalize(value: &str) -> String {
    let mut chars = value.chars();
    match chars.next() {
        Some(first) => first.to_uppercase().chain(chars).collect(),
        None => String::new(),
    }
}

fn subscription_type_from_organization(organization_type: Option<&str>) -> Option<String> {
    let trimmed = organization_type?.trim();
    let suffix = trimmed.strip_prefix("claude_")?;
    (!suffix.is_empty()).then(|| suffix.to_string())
}

fn is_multiplier(tier: &str) -> bool {
    let Some((number, suffix)) = tier.split_once('x') else {
        // `split_once` catches lowercase only; check uppercase X too.
        if let Some((number, suffix)) = tier.split_once('X') {
            return !number.is_empty()
                && number.bytes().all(|byte| byte.is_ascii_digit())
                && suffix.is_empty();
        }
        return false;
    };
    !number.is_empty() && number.bytes().all(|byte| byte.is_ascii_digit()) && suffix.is_empty()
}

fn build_claude_plan(
    subscription_type: Option<&str>,
    rate_limit_tier: Option<&str>,
) -> Option<String> {
    let subscription = subscription_type.filter(|value| !value.is_empty())?;
    let label = capitalize(subscription);
    if let Some(tier) = rate_limit_tier
        .and_then(|tier| tier.split('_').next_back())
        .filter(|tier| is_multiplier(tier))
    {
        Some(format!("{label} {tier}"))
    } else {
        Some(label)
    }
}

fn prune_profile_cache(runtime: &mut Runtime, now_ms: i64) {
    let stale: Vec<String> = runtime
        .profile_cache
        .iter()
        .filter(|(_, entry)| now_ms - entry.at_ms >= PROFILE_TTL_MS)
        .map(|(key, _)| key.clone())
        .collect();
    for key in stale {
        runtime.profile_cache.remove(&key);
        runtime.profile_order.retain(|candidate| *candidate != key);
    }
}

fn cached_profile(runtime: &mut Runtime, token: &str, now_ms: i64) -> Option<ProfileCacheEntry> {
    prune_profile_cache(runtime, now_ms);
    runtime.profile_cache.get(&sha256_hex(token)).cloned()
}

fn insert_profile_cache(
    runtime: &mut Runtime,
    token_hash: String,
    result: Result<Identity, u16>,
    now_ms: i64,
) {
    if !runtime.profile_cache.contains_key(&token_hash) {
        while runtime.profile_cache.len() >= PROFILE_CACHE_LIMIT {
            let Some(oldest) = runtime.profile_order.pop_front() else {
                break;
            };
            runtime.profile_cache.remove(&oldest);
        }
        runtime.profile_order.push_back(token_hash.clone());
    }
    runtime.profile_cache.insert(
        token_hash,
        ProfileCacheEntry {
            at_ms: now_ms,
            result,
        },
    );
}

enum ProfileError {
    Rejected(u16),
    RateLimited(i64),
    Other(String),
}

fn read_profile(
    runtime: &mut Runtime,
    token: &str,
    login: &str,
    now_ms: i64,
    deadline: Instant,
) -> Result<Identity, ProfileError> {
    prune_profile_cache(runtime, now_ms);
    let token_hash = sha256_hex(token);
    if let Some(entry) = runtime.profile_cache.get(&token_hash) {
        return match &entry.result {
            Ok(identity) => Ok(identity.clone()),
            Err(status) => Err(ProfileError::Rejected(*status)),
        };
    }
    if let Some(until) = active_wait(runtime, login, now_ms) {
        return Err(ProfileError::RateLimited(until));
    }
    let base = base_url("CLAUDE", DEFAULT_BASE);
    let url = format!("{base}/api/oauth/profile");
    let headers = [
        ("Authorization", format!("Bearer {token}")),
        ("anthropic-beta", OAUTH_BETA.to_string()),
    ];
    let timeout =
        super::remaining_budget(deadline, Duration::from_secs(15)).map_err(ProfileError::Other)?;
    let response = match super::http::get(&url, &headers, timeout) {
        Ok(response) => response,
        Err(error) => return Err(ProfileError::Other(error)),
    };
    if response.status == 429 {
        let until = record_rate_limit(runtime, login, response.retry_after.as_deref(), now_ms);
        return Err(ProfileError::RateLimited(until));
    }
    if response.status == 401 || response.status == 403 {
        insert_profile_cache(runtime, token_hash, Err(response.status), now_ms);
        return Err(ProfileError::Rejected(response.status));
    }
    if response.status != 200 {
        return Err(ProfileError::Other(format!(
            "Claude profile API returned {}",
            response.status
        )));
    }
    let value: Value = match serde_json::from_str(&response.body) {
        Ok(value) => value,
        Err(_) => {
            return Err(ProfileError::Other(
                "Claude profile response is invalid".into(),
            ));
        }
    };
    let account_uuid = value["account"]["uuid"]
        .as_str()
        .filter(|uuid| !uuid.is_empty());
    let organization_uuid = value["organization"]["uuid"]
        .as_str()
        .filter(|uuid| !uuid.is_empty());
    let (Some(account_uuid), Some(organization_uuid)) = (account_uuid, organization_uuid) else {
        return Err(ProfileError::Other(
            "Claude profile response is invalid".into(),
        ));
    };
    let email = value["account"]["email"]
        .as_str()
        .filter(|email| !email.is_empty())
        .map(str::to_string);
    let display_name = value["organization"]["plan_display_name"]
        .as_str()
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .map(str::to_string);
    let organization_type = value["organization"]["organization_type"].as_str();
    let rate_limit_tier = value["organization"]["rate_limit_tier"].as_str();
    let plan = display_name.or_else(|| {
        build_claude_plan(
            subscription_type_from_organization(organization_type).as_deref(),
            rate_limit_tier,
        )
    });
    let identity = Identity {
        key: format!("{account_uuid}.{organization_uuid}"),
        label: email,
        plan,
    };
    insert_profile_cache(runtime, token_hash, Ok(identity.clone()), now_ms);
    runtime.known.insert(login.to_string(), identity.clone());
    Ok(identity)
}

// --- discovery --------------------------------------------------------------

pub(super) fn discover(
    scope: &Scope,
    overrides: Option<&EnvOverrides>,
    inner: &RegistryInner,
) -> Vec<Account> {
    let routes = match scope {
        Scope::Host => {
            let mut routes = Vec::new();
            if !should_suppress_local_claude_auth(overrides) {
                routes.push(claude_route(overrides));
            }
            routes.push(SourceRoute::Pi {
                path: pi_auth_path_scoped(overrides),
                account_key: None,
            });
            routes
        }
        Scope::Agent { provider, model } => match provider.as_str() {
            "claude" => {
                if should_suppress_local_claude_auth(overrides) {
                    Vec::new()
                } else {
                    vec![claude_route(overrides)]
                }
            }
            "pi" => {
                if model
                    .as_deref()
                    .is_some_and(|model| !model.starts_with("anthropic/"))
                {
                    Vec::new()
                } else {
                    vec![SourceRoute::Pi {
                        path: pi_auth_path_scoped(overrides),
                        account_key: None,
                    }]
                }
            }
            _ => Vec::new(),
        },
    };
    let mut runtime = inner.claude.lock().unwrap_or_else(|p| p.into_inner());
    let now_ms = super::clock_ms();
    let mut accounts = Vec::new();
    for route in routes {
        let Some(credentials) = read_route_credentials(&route) else {
            continue;
        };
        let login = route.login_key();
        let harness = route.harness().to_string();
        let provider = route.provider().to_string();
        let expired = credentials
            .oauth
            .expires_at
            .is_some_and(|expires| expires <= now_ms);
        let fallback_key = sha256_hex(&route.ordered_locator());
        if expired {
            accounts.push(Account {
                source_id: SOURCE_ID,
                key: fallback_key,
                label: None,
                logins: vec![Login {
                    harness,
                    provider,
                    route: Route::Claude(route.with_account_key(None)),
                }],
            });
            continue;
        }
        let local_key = match (
            credentials.oauth.account_uuid.as_deref(),
            credentials.oauth.organization_uuid.as_deref(),
        ) {
            (Some(account), Some(organization))
                if !account.is_empty() && !organization.is_empty() =>
            {
                Some(format!("{account}.{organization}"))
            }
            _ => None,
        };
        let (key, label, account_key) = if let Some(local_key) = local_key {
            let cached = cached_profile(&mut runtime, &credentials.oauth.access_token, now_ms);
            let known = runtime.known.get(&login).cloned();
            let label = cached
                .as_ref()
                .and_then(|entry| entry.result.as_ref().ok())
                .filter(|identity| identity.key == local_key)
                .and_then(|identity| identity.label.clone())
                .or_else(|| {
                    known
                        .filter(|identity| identity.key == local_key)
                        .and_then(|identity| identity.label)
                });
            (local_key.clone(), label, Some(local_key))
        } else {
            let deadline = Instant::now() + Duration::from_secs(15);
            match read_profile(
                &mut runtime,
                &credentials.oauth.access_token,
                &login,
                now_ms,
                deadline,
            ) {
                Ok(identity) => (identity.key.clone(), identity.label, Some(identity.key)),
                Err(ProfileError::Rejected(_)) => (fallback_key, None, None),
                Err(ProfileError::RateLimited(_)) | Err(ProfileError::Other(_)) => {
                    match runtime.known.get(&login).cloned() {
                        Some(identity) => {
                            (identity.key.clone(), identity.label, Some(identity.key))
                        }
                        None => (fallback_key, None, None),
                    }
                }
            }
        };
        accounts.push(Account {
            source_id: SOURCE_ID,
            key,
            label,
            logins: vec![Login {
                harness,
                provider,
                route: Route::Claude(route.with_account_key(account_key)),
            }],
        });
    }
    accounts
}

// --- fetch ------------------------------------------------------------------

fn scoped_window(
    id: String,
    label: String,
    short_label: String,
    used_pct: Option<f64>,
    resets_at: Option<String>,
    tone: ProviderUsageTone,
) -> ProviderUsageWindow {
    ProviderUsageWindow {
        id,
        label,
        short_label: Some(short_label),
        summary: None,
        used_pct: used_pct.and_then(super::number_from_f64),
        remaining_pct: used_pct
            .map(|used| (100.0 - used).max(0.0))
            .and_then(super::number_from_f64),
        resets_at,
        duration_seconds: super::number_from_f64((7 * 86400) as f64),
        runs_out_at: None,
        shortfall_pct: None,
        tone: Some(tone),
    }
}

fn unscoped_window(
    id: &str,
    label: &str,
    short_label: &str,
    duration_seconds: u64,
    used_pct: f64,
    resets_at: Option<String>,
) -> ProviderUsageWindow {
    ProviderUsageWindow {
        id: id.into(),
        label: label.into(),
        short_label: Some(short_label.into()),
        summary: Some(true),
        used_pct: super::number_from_f64(used_pct),
        remaining_pct: super::number_from_f64((100.0 - used_pct).max(0.0)),
        resets_at,
        duration_seconds: super::number_from_f64(duration_seconds as f64),
        runs_out_at: None,
        shortfall_pct: None,
        tone: Some(tone_from_used(Some(used_pct))),
    }
}

fn parse_usage_window(value: Option<&Value>) -> Result<Option<(f64, Option<String>)>, String> {
    let Some(value) = value.filter(|value| !value.is_null()) else {
        return Ok(None);
    };
    let object = value
        .as_object()
        .ok_or_else(|| "Claude usage response is invalid".to_string())?;
    let Some(utilization) = object.get("utilization").and_then(number_value) else {
        return Ok(None);
    };
    let resets_at = super::valid_iso_value(object.get("resets_at"));
    Ok(Some((utilization, resets_at)))
}

fn normalize_name(name: &str) -> String {
    let mut out = String::new();
    let mut last_underscore = false;
    for ch in name.to_ascii_lowercase().chars() {
        if ch.is_ascii_alphanumeric() {
            out.push(ch);
            last_underscore = false;
        } else if !last_underscore && !out.is_empty() {
            out.push('_');
            last_underscore = true;
        }
    }
    while out.ends_with('_') {
        out.pop();
    }
    out
}

#[derive(Debug, Clone)]
struct ScopedLimit {
    dimension: &'static str,
    id: Option<String>,
    name: String,
    used_pct: Option<f64>,
    resets_at: Option<String>,
}

fn scoped_limit_entry(limit: &Value) -> Option<ScopedLimit> {
    if limit.get("kind").and_then(Value::as_str) != Some("weekly_scoped") {
        return None;
    }
    let percent = match limit.get("percent") {
        None | Some(Value::Null) => None,
        Some(value) => Some(number_value(value)?),
    };
    let resets_at = super::valid_iso_value(limit.get("resets_at"));
    let scope = limit.get("scope")?;
    for dimension in ["model", "surface"] {
        let Some(entry) = scope.get(dimension).and_then(Value::as_object) else {
            continue;
        };
        let id = entry
            .get("id")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_string);
        let name = entry
            .get("display_name")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_string)
            .or_else(|| id.clone());
        if let Some(name) = name {
            return Some(ScopedLimit {
                dimension,
                id,
                name,
                used_pct: percent,
                resets_at,
            });
        }
    }
    None
}

fn same_limit(a: &ScopedLimit, b: &ScopedLimit) -> bool {
    if a.dimension != b.dimension {
        return false;
    }
    if let (Some(a_id), Some(b_id)) = (&a.id, &b.id) {
        return a_id == b_id;
    }
    normalize_name(&a.name) == normalize_name(&b.name)
}

fn read_usage_response(
    value: &Value,
    plan_label: Option<String>,
) -> Result<UsageEntryReport, String> {
    let object = value
        .as_object()
        .ok_or_else(|| "Claude usage response is invalid".to_string())?;
    let five = parse_usage_window(object.get("five_hour"))?;
    let seven = parse_usage_window(object.get("seven_day"))?;
    let opus = parse_usage_window(object.get("seven_day_opus"))?;
    let omelette = parse_usage_window(object.get("seven_day_omelette"))?;
    let mut windows = Vec::new();
    if let Some((used, resets_at)) = five {
        windows.push(unscoped_window(
            "five_hour",
            "Session",
            "5h",
            5 * 3600,
            used,
            resets_at,
        ));
    }
    if let Some((used, resets_at)) = seven {
        windows.push(unscoped_window(
            "weekly",
            "Weekly",
            "wk",
            7 * 86400,
            used,
            resets_at,
        ));
    }
    let mut scoped = Vec::new();
    if let Some((used, resets_at)) = opus {
        scoped.push(ScopedLimit {
            dimension: "model",
            id: None,
            name: "Opus".into(),
            used_pct: Some(used),
            resets_at,
        });
    }
    if let Some((used, resets_at)) = omelette {
        scoped.push(ScopedLimit {
            dimension: "model",
            id: None,
            name: "Omelette".into(),
            used_pct: Some(used),
            resets_at,
        });
    }
    if let Some(limits) = object.get("limits").and_then(Value::as_array) {
        for raw in limits {
            let Some(limit) = scoped_limit_entry(raw) else {
                continue;
            };
            if let Some(index) = scoped.iter().position(|twin| same_limit(twin, &limit)) {
                let twin = scoped[index].clone();
                scoped[index] = ScopedLimit {
                    used_pct: limit.used_pct.or(twin.used_pct),
                    resets_at: limit.resets_at.or(twin.resets_at),
                    ..limit
                };
            } else {
                scoped.push(limit);
            }
        }
    }
    let mut taken = Vec::new();
    for limit in scoped {
        let base = format!(
            "weekly_{}_{}",
            limit.dimension,
            limit
                .id
                .clone()
                .unwrap_or_else(|| normalize_name(&limit.name))
        );
        let mut id = base.clone();
        let mut suffix = 2;
        while taken.contains(&id) {
            id = format!("{base}_{suffix}");
            suffix += 1;
        }
        taken.push(id.clone());
        windows.push(scoped_window(
            id,
            format!("Weekly \u{00b7} {}", limit.name),
            format!("wk {}", limit.name),
            limit.used_pct,
            limit.resets_at,
            tone_from_used(limit.used_pct),
        ));
    }
    let extra_usage = object.get("extra_usage").filter(|value| !value.is_null());
    let extra_enabled = extra_usage
        .and_then(|extra| extra.get("is_enabled"))
        .and_then(Value::as_bool);
    let monthly_limit = extra_usage
        .and_then(|extra| extra.get("monthly_limit"))
        .and_then(number_value);
    let used_credits = extra_usage
        .and_then(|extra| extra.get("used_credits"))
        .and_then(number_value);
    let currency = extra_usage
        .and_then(|extra| extra.get("currency"))
        .and_then(Value::as_str);
    if windows.is_empty() && extra_enabled != Some(false) {
        if let (Some(used), Some(limit)) = (used_credits, monthly_limit)
            && limit > 0.0
        {
            let used_pct = (used / limit) * 100.0;
            windows.push(ProviderUsageWindow {
                id: "extra_usage_monthly".into(),
                label: "Monthly spend".into(),
                short_label: Some("mo".into()),
                summary: Some(true),
                used_pct: super::number_from_f64(used_pct),
                remaining_pct: super::number_from_f64((100.0 - used_pct).max(0.0)),
                resets_at: None,
                duration_seconds: None,
                runs_out_at: None,
                shortfall_pct: None,
                tone: Some(tone_from_used(Some(used_pct))),
            });
        }
    }
    let mut balances = Vec::new();
    if currency.is_some_and(|currency| currency.eq_ignore_ascii_case("USD")) {
        let used = used_credits.map(|credits| credits / 100.0);
        let limit = monthly_limit.map(|limit| limit / 100.0);
        if used.is_some() || limit.is_some() {
            let remaining = used.zip(limit).map(|(used, limit)| (limit - used).max(0.0));
            let pct = used
                .zip(limit)
                .and_then(|(used, limit)| (limit > 0.0).then_some((used / limit) * 100.0));
            balances.push(ProviderUsageBalance {
                id: "extra_usage_monthly".into(),
                label: "Extra usage".into(),
                short_label: Some("extra".into()),
                used: used.and_then(super::number_from_f64),
                remaining: remaining.and_then(super::number_from_f64),
                limit: limit.and_then(super::number_from_f64),
                unit: ProviderUsageBalanceUnit::Usd,
                resets_at: None,
                tone: Some(tone_from_used(pct)),
            });
        }
    }
    let details = match extra_enabled {
        Some(enabled) => vec![ProviderUsageDetail {
            id: "extra_usage".into(),
            label: "Extra usage".into(),
            value: if enabled { "Enabled" } else { "Disabled" }.into(),
            tone: None,
        }],
        None => Vec::new(),
    };
    Ok(super::available_report(
        plan_label,
        windows,
        Some(balances),
        Some(details),
    ))
}

fn fetch_route(
    runtime: &mut Runtime,
    route: &SourceRoute,
    deadline: Instant,
) -> Result<UsageEntryReport, String> {
    let credentials = read_route_credentials(route)
        .ok_or_else(|| "Claude login store no longer exists".to_string())?;
    let refreshed_by = route.refreshed_by();
    let now_ms = super::clock_ms();
    if let Some(expires) = credentials.oauth.expires_at
        && expires <= now_ms
    {
        return Ok(UsageEntryReport::Unavailable(UnavailableReportData {
            problem: UsageProblem::Expired {
                expires_at: super::iso_from_ms(expires),
                refreshed_by: Some(refreshed_by.to_string()),
            },
        }));
    }
    let login = route.login_key();
    let oauth = &credentials.oauth;
    let local_key = match (
        oauth.account_uuid.as_deref(),
        oauth.organization_uuid.as_deref(),
    ) {
        (Some(account), Some(organization)) if !account.is_empty() && !organization.is_empty() => {
            Some(format!("{account}.{organization}"))
        }
        _ => None,
    };
    if let (Some(local_key), Some(expected)) = (local_key.as_deref(), route.account_key())
        && local_key != expected
    {
        return Err(
            "This Claude login now belongs to a different account. Refresh the usage list.".into(),
        );
    }
    let profile: Option<Identity> = if route.account_key().is_some() {
        match read_profile(runtime, &oauth.access_token, &login, now_ms, deadline) {
            Ok(identity) => {
                if let Some(expected) = route.account_key()
                    && identity.key != expected
                {
                    return Err(
                        "This Claude login now belongs to a different account. Refresh the usage list."
                            .into(),
                    );
                }
                runtime.known.insert(login.clone(), identity.clone());
                Some(identity)
            }
            Err(ProfileError::Rejected(status)) => {
                return Ok(UsageEntryReport::Unavailable(UnavailableReportData {
                    problem: UsageProblem::Rejected {
                        status: i64::from(status),
                        refreshed_by: Some(refreshed_by.to_string()),
                    },
                }));
            }
            Err(ProfileError::RateLimited(until)) => {
                return Ok(super::error_report(
                    "Rate limited by Claude.",
                    Some(super::iso_from_ms(until)),
                ));
            }
            Err(ProfileError::Other(error)) => return Err(error),
        }
    } else {
        match cached_profile(runtime, &oauth.access_token, now_ms) {
            Some(entry) => match entry.result {
                Ok(identity) => {
                    if let Some(expected) = route.account_key()
                        && identity.key != expected
                    {
                        return Err(
                            "This Claude login now belongs to a different account. Refresh the usage list."
                                .into(),
                        );
                    }
                    Some(identity)
                }
                Err(status) => {
                    return Ok(UsageEntryReport::Unavailable(UnavailableReportData {
                        problem: UsageProblem::Rejected {
                            status: i64::from(status),
                            refreshed_by: Some(refreshed_by.to_string()),
                        },
                    }));
                }
            },
            None => None,
        }
    };
    if let Some(until) = active_wait(runtime, &login, now_ms) {
        return Ok(super::error_report(
            "Rate limited by Claude.",
            Some(super::iso_from_ms(until)),
        ));
    }
    let base = base_url("CLAUDE", DEFAULT_BASE);
    let url = format!("{base}/api/oauth/usage");
    let headers = [
        ("Authorization", format!("Bearer {}", oauth.access_token)),
        ("anthropic-beta", OAUTH_BETA.to_string()),
    ];
    let timeout = super::remaining_budget(deadline, Duration::from_secs(15))?;
    let response = super::http::get(&url, &headers, timeout)?;
    if response.status == 429 {
        let until = record_rate_limit(runtime, &login, response.retry_after.as_deref(), now_ms);
        return Ok(super::error_report(
            "Rate limited by Claude.",
            Some(super::iso_from_ms(until)),
        ));
    }
    if response.status == 401 || response.status == 403 {
        return Ok(UsageEntryReport::Unavailable(UnavailableReportData {
            problem: UsageProblem::Rejected {
                status: i64::from(response.status),
                refreshed_by: Some(refreshed_by.to_string()),
            },
        }));
    }
    if response.status != 200 {
        return Err(format!("Claude usage API returned {}", response.status));
    }
    let value: Value = serde_json::from_str(&response.body)
        .map_err(|_| "Claude usage response is invalid".to_string())?;
    decay_rate_limit(runtime, &login);
    let plan_label = profile.and_then(|identity| identity.plan).or_else(|| {
        build_claude_plan(
            oauth.subscription_type.as_deref(),
            oauth.rate_limit_tier.as_deref(),
        )
    });
    read_usage_response(&value, plan_label)
}

pub(super) fn route_matches(route: &SourceRoute, overrides: Option<&EnvOverrides>) -> bool {
    match route {
        SourceRoute::File { path, .. } => {
            *path
                == claude_config_dir(overrides)
                    .join(".credentials.json")
                    .to_string_lossy()
        }
        SourceRoute::Keychain {
            service, account, ..
        } => {
            let (expected_service, expected_account) = claude_keychain_route(overrides);
            *service == expected_service && *account == expected_account
        }
        SourceRoute::Pi { path, .. } => *path == pi_auth_path_scoped(overrides),
    }
}

pub(super) fn fetch(
    route: &SourceRoute,
    inner: &RegistryInner,
    deadline: Instant,
) -> Result<UsageEntryReport, String> {
    let mut runtime = inner.claude.lock().unwrap_or_else(|p| p.into_inner());
    fetch_route(&mut runtime, route, deadline)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keychain_service_hashes_the_nfc_normalized_config_dir() {
        let service = keychain_service_for(
            None,
            Some("/Users/Jose\u{0301}/.paseo/providers/claude-work"),
        );
        assert_eq!(service, "Claude Code-credentials-4f13ce40");
    }

    #[test]
    fn explicit_empty_secure_storage_dir_forces_the_plain_service_name() {
        assert_eq!(
            keychain_service_for(Some(""), Some("/fixture/other")),
            "Claude Code-credentials"
        );
        assert_eq!(
            keychain_service_for(Some("/fixture/secure"), Some("/fixture/other")),
            format!(
                "Claude Code-credentials-{}",
                &sha256_hex("/fixture/secure")[..8]
            )
        );
    }

    #[test]
    fn keychain_account_falls_back_for_unsafe_user_names() {
        assert_eq!(
            claude_keychain_account(Some("alice.bob-1_2")),
            "alice.bob-1_2"
        );
        assert_eq!(
            claude_keychain_account(Some("bad user")),
            "claude-code-user"
        );
        assert_eq!(claude_keychain_account(None), "claude-code-user");
    }

    #[test]
    fn rate_limit_waits_escalate_cap_and_decay() {
        let mut runtime = Runtime::default();
        let now = 1_000_000;
        let first = record_rate_limit(&mut runtime, "login", Some("0"), now);
        assert!(first >= now + 5 * 60_000);
        assert!(first <= now + 5 * 60_000 + 2 * 60_000);
        let second = record_rate_limit(&mut runtime, "login", Some("0"), first);
        assert!(second >= first + 15 * 60_000);
        let third = record_rate_limit(&mut runtime, "login", Some("0"), second);
        assert!(third >= second + 30 * 60_000);
        let fourth = record_rate_limit(&mut runtime, "login", Some("0"), third);
        assert!(fourth >= third + 60 * 60_000);
        assert!(fourth <= third + 60 * 60_000);
        assert!(active_wait(&runtime, "login", third).is_some());
        decay_rate_limit(&mut runtime, "login");
        assert!(runtime.waits["login"].strikes == 3);
    }

    #[test]
    fn retry_after_parses_seconds_and_http_dates() {
        let now = 1_790_000_000_000;
        assert_eq!(retry_after_ms(Some("30"), now), 30_000);
        assert_eq!(retry_after_ms(Some("3233"), now), 3_233_000);
        assert_eq!(retry_after_ms(Some("soon"), now), 0);
        assert_eq!(retry_after_ms(Some("-30"), now), 0);
        assert_eq!(retry_after_ms(None, now), 0);
        let past = httpdate::fmt_http_date(
            std::time::UNIX_EPOCH + Duration::from_millis((now - 3_600_000) as u64),
        );
        let future = httpdate::fmt_http_date(
            std::time::UNIX_EPOCH + Duration::from_millis((now + 3_600_000) as u64),
        );
        assert_eq!(retry_after_ms(Some(&past), now), 0);
        assert_eq!(retry_after_ms(Some(&future), now), 3_600_000);
    }

    #[test]
    fn build_plan_keeps_only_multiplier_tiers() {
        assert_eq!(
            build_claude_plan(Some("max"), Some("default_claude_max_20x")).as_deref(),
            Some("Max 20x")
        );
        assert_eq!(
            build_claude_plan(Some("pro"), Some("default_claude_ai")).as_deref(),
            Some("Pro")
        );
        assert_eq!(build_claude_plan(Some("max"), None).as_deref(), Some("Max"));
        assert_eq!(build_claude_plan(Some("pro"), None).as_deref(), Some("Pro"));
        assert_eq!(build_claude_plan(None, Some("default_claude_max_5x")), None);
    }

    #[test]
    fn keychain_route_covers_unset_empty_and_nonempty_dirs() {
        let overrides = |pairs: &[(&str, &str)]| -> EnvOverrides {
            pairs
                .iter()
                .map(|(key, value)| (key.to_string(), value.to_string()))
                .collect()
        };
        let hashed = |path: &str| format!("Claude Code-credentials-{}", &sha256_hex(path)[..8]);
        let route = claude_keychain_route(Some(&overrides(&[
            ("CLAUDE_CONFIG_DIR", "/fixture/work"),
            ("USER", "alice"),
        ])));
        assert_eq!(route, (hashed("/fixture/work"), "alice".into()));

        let route = claude_keychain_route(Some(&overrides(&[
            ("CLAUDE_CONFIG_DIR", "/fixture/work"),
            ("CLAUDE_SECURESTORAGE_CONFIG_DIR", ""),
            ("USER", "alice"),
        ])));
        assert_eq!(route, ("Claude Code-credentials".into(), "alice".into()));

        let route = claude_keychain_route(Some(&overrides(&[
            ("CLAUDE_CONFIG_DIR", "/fixture/work"),
            ("CLAUDE_SECURESTORAGE_CONFIG_DIR", "/fixture/secure"),
            ("USER", "bad user"),
        ])));
        assert_eq!(
            route,
            (hashed("/fixture/secure"), "claude-code-user".into())
        );

        let route = claude_keychain_route(Some(&overrides(&[("USER", "alice")])));
        assert_eq!(route, ("Claude Code-credentials".into(), "alice".into()));
        let (service, _) = claude_keychain_route(Some(&EnvOverrides::new()));
        assert_eq!(service, "Claude Code-credentials");
    }
}
