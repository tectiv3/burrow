//! Usage reports: three built-in sources (OpenCode Go, Claude, Codex), an
//! in-memory TTL cache, live observation merging, and the two wire handlers.

mod claude;
mod codex;
mod http;
mod opencode_go;

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use burrow_protocol::envelope::{rpc_error, session};
use burrow_protocol::usage::{
    AvailableReportData, AvailableUsageReport, ErrorReportData, LIST_REPORTS_REQUEST,
    LIST_REPORTS_RESPONSE, LIST_REPORTS_UPDATE, PROVIDER_USAGE_LIST_REQUEST,
    PROVIDER_USAGE_LIST_RESPONSE, ProviderInstanceRef, ProviderUsage, ProviderUsageBalance,
    ProviderUsageDetail, ProviderUsageStatus, ProviderUsageTone, ProviderUsageWindow,
    REQUEST_KINDS, USAGE_REPORT_CHANGED_EVENT, UnavailableReportData, UsageAccount,
    UsageEntryReport, UsageLastSuccessful, UsageListReportsRequest, UsageListReportsResponse,
    UsageListReportsUpdate, UsageLoginError, UsageLoginErrorReport, UsageProblem,
    UsageRefreshDeferred, UsageReportChangedKind, UsageReportChangedStatus, UsageReportEntry,
};
use serde_json::{Number, Value};
use sha2::{Digest, Sha256};

pub use self::registry_types::Registry;
use crate::agent_requests::Late;
use crate::clock;
use crate::daemon::Daemon;
use crate::store::StoreEvent;

const GRACE_MS: i64 = 30 * 60 * 1000;
const FETCH_BUDGET: Duration = Duration::from_secs(20);
const MAX_PARALLEL_LOGINS: usize = 4;

pub const KINDS: &[&str] = REQUEST_KINDS;

mod registry_types {
    use super::*;

    #[derive(Clone)]
    pub struct Registry {
        pub(super) inner: Arc<RegistryInner>,
    }

    impl Default for Registry {
        fn default() -> Self {
            Self::new()
        }
    }

    impl Registry {
        pub fn new() -> Self {
            Self {
                inner: Arc::new(RegistryInner {
                    state: Mutex::new(State::default()),
                    claude: Mutex::new(claude::Runtime::default()),
                }),
            }
        }
    }
}

pub(crate) struct RegistryInner {
    pub(crate) state: Mutex<State>,
    pub(crate) claude: Mutex<claude::Runtime>,
}

#[derive(Default)]
pub(crate) struct State {
    cache: HashMap<String, Cached>,
    successful: HashMap<String, Successful>,
    backoffs: HashMap<String, Backoff>,
    failures: HashMap<String, u32>,
    in_flight: HashMap<String, Arc<InFlight>>,
    next_sequence: u64,
}

struct InFlight {
    result: Mutex<Option<UsageReportEntry>>,
    ready: Condvar,
}

impl InFlight {
    fn new() -> Self {
        Self {
            result: Mutex::new(None),
            ready: Condvar::new(),
        }
    }

    fn complete(&self, entry: UsageReportEntry) {
        let mut result = self.result.lock().unwrap_or_else(|p| p.into_inner());
        *result = Some(entry);
        self.ready.notify_all();
    }

    fn wait(&self) -> Option<UsageReportEntry> {
        let mut result = self.result.lock().unwrap_or_else(|p| p.into_inner());
        while result.is_none() {
            result = self.ready.wait(result).unwrap_or_else(|p| p.into_inner());
        }
        result.clone()
    }
}

#[derive(Clone)]
struct Cached {
    entry: UsageReportEntry,
    fresh_until_ms: i64,
    logins: Vec<Login>,
    login_signature: String,
    sequence: u64,
}

#[derive(Clone)]
struct Successful {
    fetched_at: String,
    report: AvailableReportData,
}

#[derive(Clone)]
struct Backoff {
    started_ms: i64,
    #[allow(dead_code)]
    reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Route {
    OpenCodeGo(opencode_go::SourceRoute),
    Claude(claude::SourceRoute),
    Codex(codex::SourceRoute),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Login {
    pub harness: String,
    pub provider: String,
    pub route: Route,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Account {
    pub source_id: &'static str,
    pub key: String,
    pub label: Option<String>,
    pub logins: Vec<Login>,
}

impl Account {
    fn id(&self) -> String {
        format!("{}:{}", self.source_id, self.key)
    }
}

#[derive(Debug, Clone)]
pub(super) enum Scope {
    Host,
    Agent {
        provider: String,
        model: Option<String>,
    },
}

// --- shared helpers ---------------------------------------------------------

pub(super) fn clock_ms() -> i64 {
    // Tests advance this offset to exercise TTL expiry and Retry-After backoff
    // without sleeping through the real windows.
    let offset = std::env::var("BURROW_USAGE_CLOCK_OFFSET_MS")
        .ok()
        .and_then(|value| value.trim().parse::<i64>().ok())
        .unwrap_or(0);
    clock::now_ms().saturating_add(offset)
}

pub(super) fn iso_from_ms(ms: i64) -> String {
    clock::iso_from_ms(ms)
}

pub(super) fn number_from_f64(value: f64) -> Option<Number> {
    if !value.is_finite() {
        return None;
    }
    if value.fract() == 0.0 && value.abs() < 9.0e15 {
        Some(Number::from(value as i64))
    } else {
        Number::from_f64(value)
    }
}

pub(super) fn number_to_f64(value: Option<&Number>) -> Option<f64> {
    value
        .and_then(Number::as_f64)
        .filter(|value| value.is_finite())
}

pub(super) fn available_report(
    plan_label: Option<String>,
    windows: Vec<ProviderUsageWindow>,
    balances: Option<Vec<ProviderUsageBalance>>,
    details: Option<Vec<ProviderUsageDetail>>,
) -> UsageEntryReport {
    UsageEntryReport::Available(AvailableReportData {
        plan_label,
        observed_at: None,
        windows,
        balances,
        details,
    })
}

pub(super) fn error_report(error: impl Into<String>, retry_at: Option<String>) -> UsageEntryReport {
    UsageEntryReport::Error(ErrorReportData {
        error: error.into(),
        retry_at,
    })
}

pub(super) fn valid_iso(value: Option<&str>) -> Option<String> {
    let value = value?.trim();
    (!value.is_empty() && clock::parse_iso_ms(value).is_some()).then(|| value.to_string())
}

pub(super) fn valid_iso_value(value: Option<&Value>) -> Option<String> {
    valid_iso(value.and_then(Value::as_str))
}

pub(super) fn remaining_budget(deadline: Instant, max: Duration) -> Result<Duration, String> {
    let now = Instant::now();
    if now >= deadline {
        return Err("Usage request timed out".into());
    }
    Ok((deadline - now).min(max))
}

pub(super) type EnvOverrides = BTreeMap<String, String>;

pub(super) fn env_value_scoped(key: &str, overrides: Option<&EnvOverrides>) -> Option<String> {
    if let Some(overrides) = overrides
        && let Some(value) = overrides.get(key)
    {
        return Some(value.clone());
    }
    std::env::var(key).ok()
}

pub(super) fn env_nonempty_scoped(key: &str, overrides: Option<&EnvOverrides>) -> Option<String> {
    env_value_scoped(key, overrides)
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

pub(super) fn home_dir_scoped(overrides: Option<&EnvOverrides>) -> PathBuf {
    env_nonempty_scoped("HOME", overrides)
        .or_else(|| env_nonempty_scoped("USERPROFILE", overrides))
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."))
}

pub(super) fn resolve_path(path: &Path) -> PathBuf {
    std::path::absolute(path).unwrap_or_else(|_| path.to_path_buf())
}

fn pi_agent_dir_scoped(overrides: Option<&EnvOverrides>) -> PathBuf {
    match env_nonempty_scoped("PI_CODING_AGENT_DIR", overrides) {
        None => home_dir_scoped(overrides).join(".pi").join("agent"),
        Some(configured) if configured == "~" => home_dir_scoped(overrides),
        Some(configured) if configured.starts_with("~/") => {
            home_dir_scoped(overrides).join(&configured[2..])
        }
        Some(configured) => resolve_path(Path::new(&configured)),
    }
}

pub(super) fn pi_auth_path_scoped(overrides: Option<&EnvOverrides>) -> String {
    pi_agent_dir_scoped(overrides)
        .join("auth.json")
        .to_string_lossy()
        .into_owned()
}

pub(super) fn is_control_free(value: &str) -> bool {
    !value.chars().any(|ch| (ch as u32) < 0x20 || ch == '\u{7f}')
}

pub(super) fn base_url(env_suffix: &str, default: &str) -> String {
    let key = format!("BURROW_USAGE_BASE_URL_{env_suffix}");
    std::env::var(key)
        .ok()
        .map(|value| value.trim().trim_end_matches('/').to_string())
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| default.to_string())
}

pub(super) fn sha256_hex(text: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(text.as_bytes());
    format!("{:x}", hasher.finalize())
}

pub(super) fn tone_from_used(used_pct: Option<f64>) -> ProviderUsageTone {
    match used_pct {
        Some(used) if used > 90.0 => ProviderUsageTone::Danger,
        Some(used) if used >= 70.0 => ProviderUsageTone::Warning,
        Some(_) => ProviderUsageTone::Ok,
        None => ProviderUsageTone::Default,
    }
}

fn source_label(source_id: &str) -> &'static str {
    match source_id {
        opencode_go::SOURCE_ID => opencode_go::SOURCE_LABEL,
        claude::SOURCE_ID => claude::SOURCE_LABEL,
        codex::SOURCE_ID => codex::SOURCE_LABEL,
        _ => "Usage",
    }
}

fn source_static(source_id: &str) -> Option<&'static str> {
    match source_id {
        opencode_go::SOURCE_ID => Some(opencode_go::SOURCE_ID),
        claude::SOURCE_ID => Some(claude::SOURCE_ID),
        codex::SOURCE_ID => Some(codex::SOURCE_ID),
        _ => None,
    }
}

fn source_ttl_ms(source_id: &str) -> i64 {
    match source_id {
        claude::SOURCE_ID => 15 * 60 * 1000,
        _ => 5 * 60 * 1000,
    }
}

fn source_providers(source_id: &str) -> &'static [&'static str] {
    match source_id {
        opencode_go::SOURCE_ID => opencode_go::PROVIDERS,
        claude::SOURCE_ID => claude::PROVIDERS,
        codex::SOURCE_ID => codex::PROVIDERS,
        _ => &[],
    }
}

fn merge_accounts(accounts: Vec<Account>) -> Vec<Account> {
    let mut merged: Vec<Account> = Vec::new();
    for account in accounts {
        if let Some(existing) = merged.iter_mut().find(|candidate| {
            candidate.source_id == account.source_id && candidate.key == account.key
        }) {
            if existing.label.is_none() && account.label.is_some() {
                existing.label = account.label;
            }
            for login in account.logins {
                if !existing.logins.contains(&login) {
                    existing.logins.push(login);
                }
            }
        } else {
            merged.push(account);
        }
    }
    merged
}

fn login_set_signature(account: &Account) -> String {
    let mut parts: Vec<String> = account
        .logins
        .iter()
        .map(|login| format!("{login:?}"))
        .collect();
    parts.sort();
    parts.dedup();
    sha256_hex(&parts.join("\n"))
}

fn provider_instances(daemon: &Daemon, source_id: &str) -> Option<Vec<ProviderInstanceRef>> {
    let allowed = source_providers(source_id);
    let mut refs: Vec<ProviderInstanceRef> = daemon
        .agents
        .by_id()
        .into_iter()
        .filter(|(id, _)| allowed.contains(&id.as_str()))
        .map(|(id, provider)| ProviderInstanceRef {
            id,
            label: provider.info().label,
        })
        .collect();
    refs.sort_by(|a, b| a.id.cmp(&b.id));
    (!refs.is_empty()).then_some(refs)
}

fn present(
    mut entry: UsageReportEntry,
    account: &Account,
    instances: Option<Vec<ProviderInstanceRef>>,
) -> UsageReportEntry {
    entry.source_label = source_label(account.source_id).to_string();
    entry.account = UsageAccount {
        label: account.label.clone(),
    };
    entry.provider_instances = instances;
    entry
}

fn not_fetched_entry(
    account: &Account,
    now_ms: i64,
    instances: Option<Vec<ProviderInstanceRef>>,
) -> UsageReportEntry {
    UsageReportEntry {
        id: account.id(),
        account: UsageAccount {
            label: account.label.clone(),
        },
        fetched_at: iso_from_ms(now_ms),
        source_id: account.source_id.to_string(),
        source_label: source_label(account.source_id).to_string(),
        icon: None,
        default_enabled: Some(false),
        provider_instances: instances,
        refresh: None,
        report: UsageEntryReport::NotFetched,
        successful_at: None,
        refresh_deferred: None,
        last_successful: None,
        login_errors: None,
    }
}

// --- handlers ---------------------------------------------------------------

pub fn handle(
    daemon: &Arc<Daemon>,
    kind: &str,
    message: &Value,
    late: &Late,
) -> Option<Vec<Value>> {
    match kind {
        LIST_REPORTS_REQUEST => {
            let request: UsageListReportsRequest = serde_json::from_value(message.clone()).ok()?;
            let daemon = daemon.clone();
            let late = late.clone();
            let registry = daemon.usage.clone();
            tokio::spawn(async move {
                let request_id = request.request_id.clone();
                let result = tokio::task::spawn_blocking(move || {
                    let mut emit = |entry: UsageReportEntry| {
                        if let Ok(payload) = serde_json::to_value(UsageListReportsUpdate {
                            request_id: request_id.clone(),
                            report: entry,
                        }) {
                            let _ = late.send(session(LIST_REPORTS_UPDATE, payload));
                        }
                    };
                    let error = registry.list_reports(&daemon, &request, &mut emit).err();
                    if let Ok(payload) = serde_json::to_value(UsageListReportsResponse {
                        request_id: request.request_id.clone(),
                        error,
                    }) {
                        let _ = late.send(session(LIST_REPORTS_RESPONSE, payload));
                    }
                })
                .await;
                if result.is_err() {
                    // The request id moved with the task; the client times out
                    // rather than receiving a mismatched frame.
                }
            });
            Some(Vec::new())
        }
        PROVIDER_USAGE_LIST_REQUEST => {
            let request: burrow_protocol::usage::ProviderUsageListRequest =
                serde_json::from_value(message.clone()).ok()?;
            let daemon = daemon.clone();
            let late = late.clone();
            let registry = daemon.usage.clone();
            tokio::spawn(async move {
                let request_id = request.request_id;
                let _ = tokio::task::spawn_blocking(move || match registry.list_legacy(&daemon) {
                    Ok((fetched_at, providers)) => {
                        if let Ok(payload) = serde_json::to_value(
                            burrow_protocol::usage::ProviderUsageListResponse {
                                request_id: request_id.clone(),
                                fetched_at,
                                providers,
                            },
                        ) {
                            let _ = late.send(session(PROVIDER_USAGE_LIST_RESPONSE, payload));
                        }
                    }
                    Err(error) => {
                        let _ = late.send(rpc_error(
                            &request_id,
                            Some(PROVIDER_USAGE_LIST_REQUEST),
                            &format!("Failed to list provider usage: {error}"),
                            "provider_usage_list_failed",
                        ));
                    }
                })
                .await;
            });
            Some(Vec::new())
        }
        _ => None,
    }
}

// --- registry ---------------------------------------------------------------

impl Registry {
    fn discover_accounts(&self, scope: &Scope, env: Option<&EnvOverrides>) -> Vec<Account> {
        let mut accounts = Vec::new();
        accounts.extend(opencode_go::discover(scope, env, &self.inner));
        accounts.extend(claude::discover(scope, env, &self.inner));
        accounts.extend(codex::discover(scope, env, &self.inner));
        merge_accounts(accounts)
    }

    fn provider_disabled(&self, daemon: &Daemon, account: &Account) -> bool {
        // Discovery is asynchronous; a provider not offered yet is unknown,
        // not disabled.
        if daemon.agents.discovering() {
            return false;
        }
        let mut hinted: Vec<&str> = Vec::new();
        for login in &account.logins {
            if !login.provider.is_empty() && !hinted.contains(&login.provider.as_str()) {
                hinted.push(login.provider.as_str());
            }
        }
        if hinted.is_empty() {
            hinted.extend(source_providers(account.source_id));
        }
        if hinted.is_empty() {
            return false;
        }
        hinted
            .iter()
            .all(|provider| daemon.agents.provider(provider).is_none())
    }

    fn fetch_login(&self, login: &Login, deadline: Instant) -> UsageEntryReport {
        let outcome = match &login.route {
            Route::OpenCodeGo(route) => opencode_go::fetch(route, &self.inner, deadline),
            Route::Claude(route) => claude::fetch(route, &self.inner, deadline),
            Route::Codex(route) => codex::fetch(route, &self.inner, deadline),
        };
        match outcome {
            Ok(report) => report,
            Err(error) => error_report(error, None),
        }
    }

    fn fetch_outcomes(
        &self,
        account: &Account,
        deadline: Instant,
    ) -> Vec<(String, UsageEntryReport)> {
        let mut outcomes = Vec::with_capacity(account.logins.len());
        for chunk in account.logins.chunks(MAX_PARALLEL_LOGINS) {
            let fetched = std::thread::scope(|scope| {
                let handles: Vec<_> = chunk
                    .iter()
                    .map(|login| {
                        let harness = login.harness.clone();
                        (
                            harness,
                            scope.spawn(move || self.fetch_login(login, deadline)),
                        )
                    })
                    .collect();
                handles
                    .into_iter()
                    .map(|(harness, handle)| {
                        let outcome = handle
                            .join()
                            .unwrap_or_else(|_| error_report("Usage fetch failed", None));
                        (harness, outcome)
                    })
                    .collect::<Vec<_>>()
            });
            outcomes.extend(fetched);
        }
        outcomes
    }

    fn process_account(
        &self,
        daemon: &Daemon,
        account: &Account,
        force: bool,
        gate: bool,
    ) -> UsageReportEntry {
        let id = account.id();
        let instances = provider_instances(daemon, account.source_id);
        if gate && self.provider_disabled(daemon, account) {
            return not_fetched_entry(account, clock_ms(), instances);
        }
        let signature = login_set_signature(account);
        if !force {
            let mut state = self.inner.state.lock().unwrap_or_else(|p| p.into_inner());
            let now = clock_ms();
            if let Some(cached) = state.cache.get_mut(&id)
                && cached.fresh_until_ms > now
                && cached.login_signature == signature
            {
                let presented = present(cached.entry.clone(), account, instances.clone());
                cached.entry = presented.clone();
                return presented;
            }
        }
        let flight_key = format!("{id}#{signature}");
        let (flight, leader, sequence) = {
            let mut state = self.inner.state.lock().unwrap_or_else(|p| p.into_inner());
            if let Some(flight) = state.in_flight.get(&flight_key).cloned() {
                (flight, false, 0)
            } else {
                if !force {
                    let now = clock_ms();
                    if let Some(cached) = state.cache.get(&id)
                        && cached.fresh_until_ms > now
                        && cached.login_signature == signature
                    {
                        let presented = present(cached.entry.clone(), account, instances.clone());
                        return presented;
                    }
                }
                state.next_sequence = state.next_sequence.wrapping_add(1).max(1);
                let sequence = state.next_sequence;
                let flight = Arc::new(InFlight::new());
                state.in_flight.insert(flight_key.clone(), flight.clone());
                (flight, true, sequence)
            }
        };
        if !leader {
            return match flight.wait() {
                Some(entry) => present(entry, account, instances),
                None => not_fetched_entry(account, clock_ms(), instances),
            };
        }
        let deadline = Instant::now() + FETCH_BUDGET;
        let fetched_at = clock::now_iso();
        let outcomes = self.fetch_outcomes(account, deadline);
        let mut login_errors = Vec::new();
        let mut report = None;
        for (harness, outcome) in &outcomes {
            if matches!(outcome, UsageEntryReport::Available(_)) {
                report = Some(outcome.clone());
                break;
            }
            if let Some(login_report) = login_error_report(outcome) {
                login_errors.push(UsageLoginError {
                    harness: harness.clone(),
                    report: login_report,
                });
            }
        }
        let report = report.unwrap_or_else(|| {
            outcomes
                .last()
                .map(|(_, outcome)| outcome.clone())
                .unwrap_or_else(|| error_report("No usage login discovered", None))
        });
        let login_errors =
            if matches!(report, UsageEntryReport::Available(_)) || login_errors.is_empty() {
                None
            } else {
                Some(login_errors)
            };
        let stored = self.store_outcome(
            account,
            report,
            login_errors,
            &fetched_at,
            sequence,
            instances.clone(),
        );
        flight.complete(stored.clone());
        let mut state = self.inner.state.lock().unwrap_or_else(|p| p.into_inner());
        state.in_flight.remove(&flight_key);
        present(stored, account, instances)
    }

    fn store_outcome(
        &self,
        account: &Account,
        report: UsageEntryReport,
        login_errors: Option<Vec<UsageLoginError>>,
        fetched_at: &str,
        sequence: u64,
        instances: Option<Vec<ProviderInstanceRef>>,
    ) -> UsageReportEntry {
        let id = account.id();
        let completed_ms = clock_ms();
        let completed_at = iso_from_ms(completed_ms);
        let ttl_ms = source_ttl_ms(account.source_id);
        let signature = login_set_signature(account);
        let mut state = self.inner.state.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(cached) = state.cache.get(&id)
            && cached.sequence > sequence
        {
            return present(cached.entry.clone(), account, instances);
        }
        let prior_success = state.successful.get(&id).cloned();
        let prior_backoff = state.backoffs.get(&id).cloned();
        let scheduled = scheduled_backoff(&report, login_errors.as_deref(), completed_ms);
        let mut entry = UsageReportEntry {
            id: id.clone(),
            account: UsageAccount {
                label: account.label.clone(),
            },
            fetched_at: fetched_at.to_string(),
            source_id: account.source_id.to_string(),
            source_label: source_label(account.source_id).to_string(),
            icon: None,
            default_enabled: None,
            provider_instances: instances.clone(),
            refresh: None,
            report: report.clone(),
            successful_at: None,
            refresh_deferred: None,
            last_successful: None,
            login_errors: None,
        };
        if let Some((reason, retry_at_ms)) = &scheduled {
            let started_ms = prior_backoff
                .as_ref()
                .map_or(completed_ms, |backoff| backoff.started_ms);
            if let Some(success) = &prior_success
                && completed_ms - started_ms < GRACE_MS
            {
                let mut deferred = entry;
                deferred.report = UsageEntryReport::Available(success.report.clone());
                deferred.successful_at = Some(success.fetched_at.clone());
                deferred.refresh_deferred = Some(UsageRefreshDeferred {
                    reason: reason.clone(),
                    retry_at: iso_from_ms(*retry_at_ms),
                });
                state.backoffs.insert(
                    id.clone(),
                    Backoff {
                        started_ms,
                        reason: reason.clone(),
                    },
                );
                let failures = state.failures.entry(id.clone()).or_insert(0);
                *failures = failures.saturating_add(1);
                let fresh_until = (*retry_at_ms).min(started_ms + GRACE_MS);
                state.cache.insert(
                    id,
                    Cached {
                        entry: deferred.clone(),
                        fresh_until_ms: fresh_until,
                        logins: account.logins.clone(),
                        login_signature: signature,
                        sequence,
                    },
                );
                return present(deferred, account, instances);
            }
        }
        let error_retry_at = result_retry_at(&report, login_errors.as_deref());
        let fresh_until_ms = if let UsageEntryReport::Available(data) = &report {
            entry.successful_at = Some(completed_at.clone());
            state.successful.insert(
                id.clone(),
                Successful {
                    fetched_at: completed_at.clone(),
                    report: data.clone(),
                },
            );
            state.backoffs.remove(&id);
            state.failures.remove(&id);
            completed_ms + ttl_ms
        } else {
            if let Some(success) = prior_success {
                entry.last_successful = Some(UsageLastSuccessful {
                    fetched_at: success.fetched_at,
                    report: AvailableUsageReport::Available(success.report),
                });
            }
            if let Some((reason, _retry_at_ms)) = &scheduled {
                let started_ms = prior_backoff
                    .as_ref()
                    .map_or(completed_ms, |backoff| backoff.started_ms);
                state.backoffs.insert(
                    id.clone(),
                    Backoff {
                        started_ms,
                        reason: reason.clone(),
                    },
                );
            } else {
                state.backoffs.remove(&id);
            }
            if matches!(report, UsageEntryReport::Error(_)) {
                let failures = state.failures.entry(id.clone()).or_insert(0);
                *failures = failures.saturating_add(1);
                if let Some(retry_at) = error_retry_at {
                    retry_at.max(completed_ms)
                } else {
                    let shift = (*failures - 1).min(5);
                    let backoff = 30_000i64.saturating_mul(1i64 << shift);
                    (completed_ms + backoff).min(completed_ms + ttl_ms)
                }
            } else {
                state.failures.remove(&id);
                completed_ms + ttl_ms
            }
        };
        entry.login_errors = login_errors;
        state.cache.insert(
            id,
            Cached {
                entry: entry.clone(),
                fresh_until_ms,
                logins: account.logins.clone(),
                login_signature: signature,
                sequence,
            },
        );
        present(entry, account, instances)
    }

    fn list_reports(
        &self,
        daemon: &Daemon,
        request: &UsageListReportsRequest,
        emit: &mut dyn FnMut(UsageReportEntry),
    ) -> Result<(), String> {
        if request.agent_id.is_some() && request.report_ids.is_some() {
            return Err("agentId and reportIds cannot be combined".into());
        }
        let force = request.force_refresh == Some(true);
        if let Some(agent_id) = &request.agent_id {
            let agent = daemon.read(|store| {
                let agent = store.find_agent(agent_id)?;
                let mut env = BTreeMap::new();
                if let Some(config) = store.provider_config(&agent.id)
                    && let Some(values) = config.get("env").and_then(Value::as_object)
                {
                    for (key, value) in values {
                        if let Some(value) = value.as_str() {
                            env.insert(key.clone(), value.to_string());
                        }
                    }
                }
                Some((agent.provider.clone(), agent.model.clone(), env))
            });
            let Some((provider, model, env)) = agent else {
                return Err(format!("Unknown agent: {agent_id}"));
            };
            let scope = Scope::Agent { provider, model };
            for account in self.discover_accounts(&scope, Some(&env)) {
                let entry = self.process_account(daemon, &account, force, false);
                emit(entry);
            }
            return Ok(());
        }
        if let Some(report_ids) = &request.report_ids {
            let mut by_id: HashMap<String, Account> = self
                .discover_accounts(&Scope::Host, None)
                .into_iter()
                .map(|account| (account.id(), account))
                .collect();
            {
                let state = self.inner.state.lock().unwrap_or_else(|p| p.into_inner());
                for id in report_ids {
                    if by_id.contains_key(id) {
                        continue;
                    }
                    if let Some(cached) = state.cache.get(id)
                        && let Some(source_id) = source_static(&cached.entry.source_id)
                    {
                        let key = id
                            .split_once(':')
                            .map(|(_, key)| key.to_string())
                            .unwrap_or_default();
                        by_id.insert(
                            id.clone(),
                            Account {
                                source_id,
                                key,
                                label: cached.entry.account.label.clone(),
                                logins: cached.logins.clone(),
                            },
                        );
                    }
                }
            }
            let mut seen = HashSet::new();
            for id in report_ids {
                if !seen.insert(id.as_str()) {
                    continue;
                }
                let Some(account) = by_id.get(id).cloned() else {
                    continue;
                };
                let entry = self.process_account(daemon, &account, force, true);
                emit(entry);
            }
            return Ok(());
        }
        for account in self.discover_accounts(&Scope::Host, None) {
            let entry = self.process_account(daemon, &account, force, true);
            emit(entry);
        }
        Ok(())
    }

    fn list_legacy(&self, daemon: &Daemon) -> Result<(String, Vec<ProviderUsage>), String> {
        let mut entries = Vec::new();
        self.list_reports(
            daemon,
            &UsageListReportsRequest {
                request_id: String::new(),
                agent_id: None,
                report_ids: None,
                force_refresh: None,
            },
            &mut |entry| entries.push(entry),
        )?;
        let fetched_at = entries
            .iter()
            .map(|entry| entry.fetched_at.clone())
            .min()
            .unwrap_or_else(clock::now_iso);
        let now_ms = clock_ms();
        let mut providers = Vec::new();
        for entry in &entries {
            let status = match &entry.report {
                UsageEntryReport::Available(_) => ProviderUsageStatus::Available,
                UsageEntryReport::Unavailable(_) => ProviderUsageStatus::Unavailable,
                UsageEntryReport::Error(_) => ProviderUsageStatus::Error,
                UsageEntryReport::NotFetched => continue,
            };
            let display_name = match &entry.account.label {
                Some(label) => format!("{} ({label})", entry.source_label),
                None => entry.source_label.clone(),
            };
            let (plan_label, windows, balances, details) = match &entry.report {
                UsageEntryReport::Available(data) => (
                    data.plan_label.clone(),
                    data.windows.clone(),
                    data.balances.clone().unwrap_or_default(),
                    data.details.clone().unwrap_or_default(),
                ),
                _ => (None, Vec::new(), Vec::new(), Vec::new()),
            };
            providers.push(ProviderUsage {
                provider_id: entry.source_id.clone(),
                display_name,
                status,
                plan_label,
                source_label: None,
                fetched_at: None,
                next_refresh_at: None,
                windows,
                balances: Some(balances),
                details: Some(details),
                error: legacy_error(&entry.report, now_ms),
            });
        }
        Ok((fetched_at, providers))
    }

    /// Merges a provider's live rate-limit observation into cached reports
    /// without fetching, announcing each report that changed.
    pub fn observe(&self, daemon: &Daemon, agent_id: &str, source_id: &str, observation: &Value) {
        let Some(observation) = parse_observation(observation) else {
            return;
        };
        let agent = daemon.read(|store| {
            let agent = store.find_agent(agent_id)?;
            let mut env = BTreeMap::new();
            if let Some(config) = store.provider_config(&agent.id)
                && let Some(values) = config.get("env").and_then(Value::as_object)
            {
                for (key, value) in values {
                    if let Some(value) = value.as_str() {
                        env.insert(key.clone(), value.to_string());
                    }
                }
            }
            Some((agent.provider.clone(), env))
        });
        let Some((agent_provider, agent_env)) = agent else {
            return;
        };
        let mut updated = Vec::new();
        {
            let mut state = self.inner.state.lock().unwrap_or_else(|p| p.into_inner());
            let targets: Vec<String> = state
                .cache
                .iter()
                .filter(|(_, cached)| {
                    cached.entry.source_id == source_id
                        && mergeable(&cached.entry.report)
                        && cached.logins.iter().any(|login| {
                            login.provider == agent_provider
                                && login_matches_env(&login.route, source_id, &agent_env)
                        })
                })
                .map(|(id, _)| id.clone())
                .collect();
            for id in targets {
                let Some(cached) = state.cache.get(&id).cloned() else {
                    continue;
                };
                let mut entry = cached.entry.clone();
                let now = clock::now_iso();
                let changed = match &entry.report {
                    UsageEntryReport::Available(_) => {
                        if let Some(report) = merge_observed_report(&entry.report, &observation) {
                            entry.report = report;
                            entry.fetched_at = now.clone();
                            entry.successful_at = Some(now.clone());
                            entry.last_successful = None;
                            entry.login_errors = None;
                            if let UsageEntryReport::Available(data) = &entry.report {
                                state.successful.insert(
                                    id.clone(),
                                    Successful {
                                        fetched_at: now,
                                        report: data.clone(),
                                    },
                                );
                            }
                            true
                        } else {
                            false
                        }
                    }
                    UsageEntryReport::Error(_) => {
                        if let Some(mut last) = entry.last_successful.clone() {
                            let current = UsageEntryReport::Available(match last.report.clone() {
                                AvailableUsageReport::Available(data) => data,
                            });
                            if let Some(report) = merge_observed_report(&current, &observation) {
                                if let UsageEntryReport::Available(data) = report {
                                    last.fetched_at = now.clone();
                                    last.report = AvailableUsageReport::Available(data.clone());
                                    entry.fetched_at = now.clone();
                                    entry.last_successful = Some(last.clone());
                                    state.successful.insert(
                                        id.clone(),
                                        Successful {
                                            fetched_at: now,
                                            report: data,
                                        },
                                    );
                                }
                                true
                            } else {
                                false
                            }
                        } else {
                            false
                        }
                    }
                    _ => false,
                };
                if changed {
                    state.next_sequence = state.next_sequence.wrapping_add(1).max(1);
                    let sequence = state.next_sequence;
                    state.cache.insert(
                        id,
                        Cached {
                            entry: entry.clone(),
                            sequence,
                            ..cached
                        },
                    );
                    updated.push(entry);
                }
            }
        }
        for entry in updated {
            let Ok(payload) = serde_json::to_value(UsageReportChangedStatus {
                status: UsageReportChangedKind::UsageReportChanged,
                report: entry,
            }) else {
                continue;
            };
            daemon.apply(|_| {
                (
                    (),
                    vec![StoreEvent::Session {
                        kind: USAGE_REPORT_CHANGED_EVENT,
                        payload,
                    }],
                )
            });
        }
    }
}

fn login_error_report(report: &UsageEntryReport) -> Option<UsageLoginErrorReport> {
    match report {
        UsageEntryReport::Unavailable(data) => {
            Some(UsageLoginErrorReport::Unavailable(data.clone()))
        }
        UsageEntryReport::Error(data) => Some(UsageLoginErrorReport::Error(data.clone())),
        _ => None,
    }
}

fn login_matches_env(route: &Route, source_id: &str, env: &EnvOverrides) -> bool {
    match (source_id, route) {
        (opencode_go::SOURCE_ID, Route::OpenCodeGo(route)) => {
            opencode_go::route_matches(route, Some(env))
        }
        (claude::SOURCE_ID, Route::Claude(route)) => claude::route_matches(route, Some(env)),
        (codex::SOURCE_ID, Route::Codex(route)) => codex::route_matches(route, Some(env)),
        _ => false,
    }
}

fn mergeable(report: &UsageEntryReport) -> bool {
    matches!(
        report,
        UsageEntryReport::Available(_) | UsageEntryReport::Error(_)
    )
}

fn retry_at_ms(report: &UsageEntryReport) -> Option<i64> {
    match report {
        UsageEntryReport::Error(ErrorReportData {
            retry_at: Some(retry_at),
            ..
        }) => clock::parse_iso_ms(retry_at),
        _ => None,
    }
}

fn result_retry_at(
    report: &UsageEntryReport,
    login_errors: Option<&[UsageLoginError]>,
) -> Option<i64> {
    if let Some(errors) = login_errors.filter(|errors| !errors.is_empty()) {
        let mut earliest = i64::MAX;
        for login in errors {
            let UsageLoginErrorReport::Error(ErrorReportData {
                retry_at: Some(retry_at),
                ..
            }) = &login.report
            else {
                return None;
            };
            let at = clock::parse_iso_ms(retry_at)?;
            earliest = earliest.min(at);
        }
        return (earliest != i64::MAX).then_some(earliest);
    }
    retry_at_ms(report)
}

fn scheduled_backoff(
    report: &UsageEntryReport,
    login_errors: Option<&[UsageLoginError]>,
    now_ms: i64,
) -> Option<(String, i64)> {
    if !matches!(report, UsageEntryReport::Error(_)) {
        return None;
    }
    let mut earliest = i64::MAX;
    let mut reason = None;
    if let Some(errors) = login_errors.filter(|errors| !errors.is_empty()) {
        for login in errors {
            let UsageLoginErrorReport::Error(ErrorReportData {
                error,
                retry_at: Some(retry_at),
            }) = &login.report
            else {
                return None;
            };
            let at = clock::parse_iso_ms(retry_at)?;
            if at <= now_ms {
                return None;
            }
            if at < earliest {
                earliest = at;
                reason = Some(error.clone());
            }
        }
    } else if let UsageEntryReport::Error(ErrorReportData {
        error,
        retry_at: Some(retry_at),
    }) = report
    {
        let at = clock::parse_iso_ms(retry_at)?;
        if at <= now_ms {
            return None;
        }
        earliest = at;
        reason = Some(error.clone());
    }
    reason.map(|reason| (reason, earliest))
}

fn legacy_error(report: &UsageEntryReport, now_ms: i64) -> Option<String> {
    match report {
        UsageEntryReport::Error(ErrorReportData { error, .. }) => Some(error.clone()),
        UsageEntryReport::Unavailable(UnavailableReportData { problem }) => Some(match problem {
            UsageProblem::NoQuota { detail } => detail.clone(),
            UsageProblem::Rejected {
                status,
                refreshed_by,
            } => format!(
                "Login rejected (HTTP {status}). {}",
                remedy(refreshed_by.as_deref())
            ),
            UsageProblem::Expired {
                expires_at,
                refreshed_by,
            } => {
                let elapsed = clock::parse_iso_ms(expires_at)
                    .map(|at| (now_ms - at).max(0))
                    .unwrap_or(0);
                let ago = if elapsed >= 86_400_000 {
                    format!("{}d ago", elapsed / 86_400_000)
                } else if elapsed >= 3_600_000 {
                    format!("{}h ago", elapsed / 3_600_000)
                } else if elapsed >= 60_000 {
                    format!("{}m ago", elapsed / 60_000)
                } else {
                    "just now".into()
                };
                format!("Login expired {ago}. {}", remedy(refreshed_by.as_deref()))
            }
        }),
        _ => None,
    }
}

fn remedy(refreshed_by: Option<&str>) -> String {
    match refreshed_by {
        Some(name) => format!("Run {name} to refresh it."),
        None => "Sign in again.".into(),
    }
}

// --- live observations ------------------------------------------------------

struct Observation {
    windows: Vec<ProviderUsageWindow>,
    balances: Option<Vec<ProviderUsageBalance>>,
    plan_label: Option<String>,
}

fn parse_observation(value: &Value) -> Option<Observation> {
    let object = value.as_object()?;
    let windows = object
        .get("windows")
        .and_then(Value::as_array)
        .map(|windows| {
            windows
                .iter()
                .filter_map(|window| {
                    serde_json::from_value::<ProviderUsageWindow>(window.clone()).ok()
                })
                .collect()
        })
        .unwrap_or_default();
    let balances = object
        .get("balances")
        .and_then(Value::as_array)
        .map(|balances| {
            balances
                .iter()
                .filter_map(|balance| {
                    serde_json::from_value::<ProviderUsageBalance>(balance.clone()).ok()
                })
                .collect()
        });
    let plan_label = object
        .get("planLabel")
        .and_then(Value::as_str)
        .map(str::to_string);
    let observation = Observation {
        windows,
        balances,
        plan_label,
    };
    let has_data = observation
        .windows
        .iter()
        .any(|window| window.used_pct.as_ref().and_then(Number::as_f64).is_some())
        || observation
            .balances
            .as_ref()
            .is_some_and(|balances| !balances.is_empty())
        || observation.plan_label.is_some();
    has_data.then_some(observation)
}

fn merge_observed_report(
    report: &UsageEntryReport,
    observation: &Observation,
) -> Option<UsageEntryReport> {
    let UsageEntryReport::Available(data) = report else {
        return None;
    };
    let mut matched = false;
    let mut new_windows: Vec<ProviderUsageWindow> = data
        .windows
        .iter()
        .map(|window| {
            let Some(update) = observation.windows.iter().find(|candidate| {
                candidate.id == window.id
                    && candidate
                        .used_pct
                        .as_ref()
                        .and_then(Number::as_f64)
                        .is_some()
            }) else {
                return window.clone();
            };
            matched = true;
            let used = number_to_f64(update.used_pct.as_ref()).unwrap_or_default();
            let mut next = window.clone();
            next.used_pct = number_from_f64(used);
            next.remaining_pct = number_from_f64(
                number_to_f64(update.remaining_pct.as_ref())
                    .unwrap_or_else(|| (100.0 - used).max(0.0)),
            );
            next.resets_at = update
                .resets_at
                .clone()
                .or_else(|| window.resets_at.clone());
            next.runs_out_at = None;
            next.shortfall_pct = None;
            next.tone = Some(update.tone.unwrap_or_else(|| tone_from_used(Some(used))));
            next
        })
        .collect();
    let mut new_balances = data.balances.clone();
    if let Some(updates) = &observation.balances
        && !updates.is_empty()
    {
        let list = new_balances.get_or_insert_with(Vec::new);
        for update in updates {
            if let Some(index) = list.iter().position(|existing| existing.id == update.id) {
                list[index] = update.clone();
            } else {
                list.push(update.clone());
            }
            matched = true;
        }
    }
    let new_plan = observation
        .plan_label
        .clone()
        .or_else(|| data.plan_label.clone());
    if !matched && (observation.plan_label.is_none() || new_plan == data.plan_label) {
        return None;
    }
    Some(UsageEntryReport::Available(AvailableReportData {
        plan_label: new_plan,
        observed_at: None,
        windows: std::mem::take(&mut new_windows),
        balances: new_balances,
        details: data.details.clone(),
    }))
}

pub fn observe(daemon: &Daemon, agent_id: &str, source_id: &str, observation: &Value) {
    daemon
        .usage
        .observe(daemon, agent_id, source_id, observation);
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn window(id: &str, label: &str, short: &str, used: f64, duration: u64) -> ProviderUsageWindow {
        ProviderUsageWindow {
            id: id.into(),
            label: label.into(),
            short_label: Some(short.into()),
            summary: Some(true),
            used_pct: number_from_f64(used),
            remaining_pct: number_from_f64((100.0 - used).max(0.0)),
            resets_at: Some("2026-01-01T00:00:00.000Z".into()),
            duration_seconds: number_from_f64(duration as f64),
            runs_out_at: Some("2026-01-01T00:00:00.000Z".into()),
            shortfall_pct: number_from_f64(1.0),
            tone: Some(tone_from_used(Some(used))),
        }
    }

    #[test]
    fn observed_windows_merge_by_id_and_keep_fetched_windows() {
        let report = available_report(
            Some("Go".into()),
            vec![
                window("five_hour", "Session", "5h", 12.0, 18_000),
                window(
                    "weekly_model_fable",
                    "Weekly · Fable",
                    "wk Fable",
                    5.0,
                    604_800,
                ),
            ],
            None,
            None,
        );
        let observation = parse_observation(&json!({
            "windows": [{
                "id": "five_hour", "label": "Session", "usedPct": 73, "remainingPct": 27,
                "resetsAt": "2026-11-26T20:40:00.000Z", "tone": "warning"
            }]
        }))
        .unwrap();
        let merged = merge_observed_report(&report, &observation).unwrap();
        let UsageEntryReport::Available(data) = merged else {
            panic!("merged must stay available");
        };
        assert_eq!(number_to_f64(data.windows[0].used_pct.as_ref()), Some(73.0));
        assert_eq!(
            number_to_f64(data.windows[0].remaining_pct.as_ref()),
            Some(27.0)
        );
        assert_eq!(data.windows[0].runs_out_at, None);
        assert_eq!(data.windows[0].shortfall_pct, None);
        assert_eq!(number_to_f64(data.windows[1].used_pct.as_ref()), Some(5.0));
    }

    #[test]
    fn observation_with_same_plan_and_no_matching_windows_changes_nothing() {
        let report = available_report(Some("Go".into()), Vec::new(), None, None);
        let observation = parse_observation(&json!({"windows": [], "planLabel": "Go"})).unwrap();
        assert!(merge_observed_report(&report, &observation).is_none());
    }

    #[test]
    fn scheduled_backoff_uses_the_earliest_login_retry() {
        let report = error_report(
            "Rate limited by Claude.",
            Some("2026-01-01T00:10:00.000Z".into()),
        );
        let errors = vec![
            UsageLoginError {
                harness: "Claude".into(),
                report: UsageLoginErrorReport::Error(ErrorReportData {
                    error: "Rate limited by Claude.".into(),
                    retry_at: Some("2026-01-01T00:10:00.000Z".into()),
                }),
            },
            UsageLoginError {
                harness: "Pi".into(),
                report: UsageLoginErrorReport::Error(ErrorReportData {
                    error: "Rate limited by Claude.".into(),
                    retry_at: Some("2026-01-01T00:05:00.000Z".into()),
                }),
            },
        ];
        let now = clock::parse_iso_ms("2026-01-01T00:00:00.000Z").unwrap();
        let (_, at) = scheduled_backoff(&report, Some(&errors), now).unwrap();
        assert_eq!(at, now + 5 * 60_000);
        assert_eq!(
            result_retry_at(&report, Some(&errors)),
            Some(now + 5 * 60_000)
        );
    }
}
