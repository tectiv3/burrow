//! The Codex usage source: Codex's auth.json, OpenCode's `openai` OAuth
//! login, and Pi's `openai-codex` OAuth login, read through the wham usage
//! endpoint.

use std::path::PathBuf;
use std::time::{Duration, Instant};

use base64::Engine;
use burrow_protocol::usage::{
    ProviderUsageBalance, ProviderUsageBalanceUnit, ProviderUsageTone, ProviderUsageWindow,
    UnavailableReportData, UsageEntryReport, UsageProblem,
};
use serde_json::{Map, Value, json};

use super::{
    Account, EnvOverrides, Login, RegistryInner, Route, Scope, base_url, env_nonempty_scoped,
    home_dir_scoped, pi_auth_path_scoped, sha256_hex, tone_from_used,
};

pub(super) const SOURCE_ID: &str = "codex";
pub(super) const SOURCE_LABEL: &str = "Codex";
pub(super) const PROVIDERS: &[&str] = &["codex", "opencode", "pi"];

const DEFAULT_BASE: &str = "https://chatgpt.com";

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SourceRoute {
    Codex {
        path: String,
        account_key: Option<String>,
    },
    OpenCode {
        path: String,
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
            Self::Codex { path, .. } => Self::Codex {
                path: path.clone(),
                account_key,
            },
            Self::OpenCode { path, .. } => Self::OpenCode {
                path: path.clone(),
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
            Self::Codex { account_key, .. }
            | Self::OpenCode { account_key, .. }
            | Self::Pi { account_key, .. } => account_key.as_deref(),
        }
    }

    fn store(&self) -> &'static str {
        match self {
            Self::Codex { .. } => "codex",
            Self::OpenCode { .. } => "opencode",
            Self::Pi { .. } => "pi",
        }
    }

    fn path(&self) -> &str {
        match self {
            Self::Codex { path, .. } | Self::OpenCode { path, .. } | Self::Pi { path, .. } => path,
        }
    }

    fn harness(&self) -> &'static str {
        match self {
            Self::Codex { .. } => "Codex",
            Self::OpenCode { .. } => "OpenCode",
            Self::Pi { .. } => "Pi",
        }
    }

    fn locator(&self) -> String {
        let quote = |value: &str| serde_json::to_string(value).unwrap_or_default();
        format!(
            "{{\"store\":{},\"path\":{}}}",
            quote(self.store()),
            quote(self.path())
        )
    }
}

#[derive(Debug, Clone)]
struct Auth {
    token: String,
    account_id: Option<String>,
    id_token: Option<String>,
    expires: Option<i64>,
}

fn simple_number(value: &Value) -> Option<f64> {
    match value {
        Value::Number(number) => number.as_f64().filter(|value| value.is_finite()),
        Value::String(text) => {
            let trimmed = text.trim();
            if trimmed.is_empty() {
                None
            } else {
                trimmed
                    .parse::<f64>()
                    .ok()
                    .filter(|value| value.is_finite())
            }
        }
        _ => None,
    }
}

fn expires_number(value: Option<&Value>) -> Option<i64> {
    value.and_then(simple_number).map(|value| value as i64)
}

fn read_json(path: &str) -> Option<Value> {
    std::fs::read_to_string(path)
        .ok()
        .and_then(|text| serde_json::from_str(&text).ok())
}

fn read_codex_auth(path: &str) -> Option<Auth> {
    let value = read_json(path)?;
    let tokens = value.get("tokens")?.as_object()?;
    let token = tokens
        .get("access_token")
        .and_then(Value::as_str)
        .filter(|token| !token.is_empty())?
        .to_string();
    let optional = |key: &str| {
        tokens
            .get(key)
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .map(str::to_string)
    };
    Some(Auth {
        token,
        account_id: optional("account_id"),
        id_token: optional("id_token"),
        expires: None,
    })
}

fn read_oauth_entry(path: &str, entry_name: &str) -> Option<Auth> {
    let value = read_json(path)?;
    let record = value.as_object()?;
    let entry = record.get(entry_name)?.as_object()?;
    if entry.get("type").and_then(Value::as_str) != Some("oauth") {
        return None;
    }
    let token = entry
        .get("access")
        .and_then(Value::as_str)
        .filter(|token| !token.is_empty())?
        .to_string();
    let account_id = entry
        .get("accountId")
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .map(str::to_string);
    Some(Auth {
        token,
        account_id,
        id_token: None,
        expires: expires_number(entry.get("expires")),
    })
}

fn read_route_auth(route: &SourceRoute) -> Option<Auth> {
    match route {
        SourceRoute::Codex { path, .. } => read_codex_auth(path),
        SourceRoute::OpenCode { path, .. } => read_oauth_entry(path, "openai"),
        SourceRoute::Pi { path, .. } => read_oauth_entry(path, "openai-codex"),
    }
}

fn opencode_auth_file(overrides: Option<&EnvOverrides>) -> String {
    let data_home = env_nonempty_scoped("XDG_DATA_HOME", overrides)
        .map(PathBuf::from)
        .unwrap_or_else(|| home_dir_scoped(overrides).join(".local").join("share"));
    data_home
        .join("opencode")
        .join("auth.json")
        .to_string_lossy()
        .into_owned()
}

fn codex_home(overrides: Option<&EnvOverrides>) -> PathBuf {
    env_nonempty_scoped("CODEX_HOME", overrides)
        .map(PathBuf::from)
        .unwrap_or_else(|| home_dir_scoped(overrides).join(".codex"))
}

fn should_suppress_local_codex_auth(overrides: Option<&EnvOverrides>) -> bool {
    env_nonempty_scoped("CODEX_API_KEY", overrides).is_some()
        || env_nonempty_scoped("CODEX_ACCESS_TOKEN", overrides).is_some()
        || env_nonempty_scoped("OPENAI_BASE_URL", overrides).is_some()
}

fn discover_routes(scope: &Scope, overrides: Option<&EnvOverrides>) -> Vec<SourceRoute> {
    match scope {
        Scope::Host => {
            let mut routes = Vec::new();
            if !should_suppress_local_codex_auth(overrides) {
                let home_codex = home_dir_scoped(overrides).join(".codex");
                let primary = codex_home(overrides).join("auth.json");
                let secondary = home_codex.join("auth.json");
                let primary_text = primary.to_string_lossy().into_owned();
                let secondary_text = secondary.to_string_lossy().into_owned();
                routes.push(SourceRoute::Codex {
                    path: primary_text.clone(),
                    account_key: None,
                });
                if secondary_text != primary_text {
                    routes.push(SourceRoute::Codex {
                        path: secondary_text,
                        account_key: None,
                    });
                }
            }
            routes.push(SourceRoute::OpenCode {
                path: opencode_auth_file(overrides),
                account_key: None,
            });
            routes.push(SourceRoute::Pi {
                path: pi_auth_path_scoped(overrides),
                account_key: None,
            });
            routes
        }
        Scope::Agent { provider, model } => match provider.as_str() {
            "codex" => {
                if should_suppress_local_codex_auth(overrides) {
                    Vec::new()
                } else {
                    vec![SourceRoute::Codex {
                        path: codex_home(overrides)
                            .join("auth.json")
                            .to_string_lossy()
                            .into_owned(),
                        account_key: None,
                    }]
                }
            }
            "pi" => {
                if model
                    .as_deref()
                    .is_some_and(|model| !model.starts_with("openai/"))
                {
                    Vec::new()
                } else {
                    vec![SourceRoute::Pi {
                        path: pi_auth_path_scoped(overrides),
                        account_key: None,
                    }]
                }
            }
            "opencode" => {
                if model
                    .as_deref()
                    .is_some_and(|model| !model.starts_with("openai/"))
                {
                    Vec::new()
                } else {
                    vec![SourceRoute::OpenCode {
                        path: opencode_auth_file(overrides),
                        account_key: None,
                    }]
                }
            }
            _ => Vec::new(),
        },
    }
}

// --- JWT account identity ---------------------------------------------------

fn jwt_claims(token: &str) -> Option<Map<String, Value>> {
    let payload = token.split('.').nth(1)?;
    let payload = payload.trim_end_matches('=');
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload)
        .or_else(|_| base64::engine::general_purpose::STANDARD_NO_PAD.decode(payload))
        .ok()?;
    let value: Value = serde_json::from_slice(&bytes).ok()?;
    value.as_object().cloned()
}

fn claim_object<'a>(
    claims: Option<&'a Map<String, Value>>,
    key: &str,
) -> Option<&'a Map<String, Value>> {
    claims?.get(key)?.as_object()
}

fn non_empty_id(value: Option<&Value>) -> Option<String> {
    value
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

fn first_id(values: impl IntoIterator<Item = Option<String>>) -> Option<String> {
    values.into_iter().flatten().find(|value| !value.is_empty())
}

fn valid_account_key(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}

fn account_identity(auth: &Auth, route: &SourceRoute) -> (String, Option<String>) {
    let access = jwt_claims(&auth.token);
    let id = auth.id_token.as_deref().and_then(jwt_claims);
    let access_auth = claim_object(access.as_ref(), "https://api.openai.com/auth");
    let id_auth = claim_object(id.as_ref(), "https://api.openai.com/auth");
    let account_id = first_id([
        auth.account_id.clone(),
        non_empty_id(access_auth.and_then(|object| object.get("chatgpt_account_id"))),
        non_empty_id(
            access
                .as_ref()
                .and_then(|object| object.get("chatgpt_account_id")),
        ),
        non_empty_id(id_auth.and_then(|object| object.get("chatgpt_account_id"))),
        non_empty_id(
            id.as_ref()
                .and_then(|object| object.get("chatgpt_account_id")),
        ),
    ]);
    let user_id = first_id([
        non_empty_id(access_auth.and_then(|object| object.get("chatgpt_user_id"))),
        non_empty_id(access_auth.and_then(|object| object.get("user_id"))),
        non_empty_id(id_auth.and_then(|object| object.get("chatgpt_user_id"))),
        non_empty_id(id_auth.and_then(|object| object.get("user_id"))),
        non_empty_id(
            access
                .as_ref()
                .and_then(|object| object.get("chatgpt_user_id")),
        ),
        non_empty_id(id.as_ref().and_then(|object| object.get("chatgpt_user_id"))),
        non_empty_id(access.as_ref().and_then(|object| object.get("sub"))),
        non_empty_id(id.as_ref().and_then(|object| object.get("sub"))),
    ]);
    let label = first_id([
        non_empty_id(
            claim_object(access.as_ref(), "https://api.openai.com/profile")
                .and_then(|object| object.get("email")),
        ),
        non_empty_id(access.as_ref().and_then(|object| object.get("email"))),
        non_empty_id(
            claim_object(id.as_ref(), "https://api.openai.com/profile")
                .and_then(|object| object.get("email")),
        ),
        non_empty_id(id.as_ref().and_then(|object| object.get("email"))),
    ]);
    let key = if user_id.is_some() || account_id.is_some() {
        let candidate = match (&user_id, &account_id) {
            (Some(user), Some(account)) => format!("{user}.{account}"),
            (Some(user), None) => user.clone(),
            (None, Some(account)) => account.clone(),
            (None, None) => unreachable!(),
        };
        if valid_account_key(&candidate) {
            candidate
        } else {
            sha256_hex(&serde_json::to_string(&json!([user_id, account_id])).unwrap_or_default())
        }
    } else {
        sha256_hex(&route.locator())
    };
    (key, label)
}

// --- discovery --------------------------------------------------------------

pub(super) fn discover(
    scope: &Scope,
    overrides: Option<&EnvOverrides>,
    _inner: &RegistryInner,
) -> Vec<Account> {
    let mut accounts: Vec<Account> = Vec::new();
    for route in discover_routes(scope, overrides) {
        let Some(auth) = read_route_auth(&route) else {
            continue;
        };
        let (key, label) = account_identity(&auth, &route);
        let login = Login {
            harness: route.harness().to_string(),
            provider: route.store().to_string(),
            route: Route::Codex(route.with_account_key(Some(key.clone()))),
        };
        if let Some(existing) = accounts.iter_mut().find(|account| account.key == key) {
            if existing.label.is_none() && label.is_some() {
                existing.label = label;
            }
            existing.logins.push(login);
        } else {
            accounts.push(Account {
                source_id: SOURCE_ID,
                key,
                label,
                logins: vec![login],
            });
        }
    }
    accounts
}

// --- response mapping -------------------------------------------------------

fn percent_encode(text: &str) -> String {
    let mut out = String::new();
    for byte in text.bytes() {
        let keep = byte.is_ascii_alphanumeric()
            || matches!(
                byte,
                b'-' | b'_' | b'.' | b'!' | b'~' | b'*' | b'\'' | b'(' | b')'
            );
        if keep {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

fn format_number(value: f64) -> String {
    if value.fract() == 0.0 {
        format!("{}", value as i64)
    } else {
        format!("{value}")
    }
}

fn duration_name(seconds: f64) -> (String, String, String) {
    if seconds == 604_800.0 {
        return ("weekly".into(), "Weekly".into(), "wk".into());
    }
    let id = if seconds == 18_000.0 {
        "five_hour".into()
    } else {
        format!("{}s", format_number(seconds))
    };
    let units = [
        (86_400.0, "day", "d"),
        (3_600.0, "hour", "h"),
        (60.0, "minute", "m"),
        (1.0, "second", "s"),
    ];
    let (size, name, short) = units
        .iter()
        .find(|(size, _, _)| (seconds % size).abs() < f64::EPSILON)
        .copied()
        .unwrap_or((1.0, "second", "s"));
    let amount = format_number(seconds / size);
    (id, format!("{amount}-{name}"), format!("{amount}{short}"))
}

struct ReportedWindow<'a> {
    duration_seconds: Option<f64>,
    scope: Option<(&'a str, &'a str)>,
    unknown: (&'a str, &'a str, &'a str),
    used_pct: Option<f64>,
    resets_at: Option<String>,
    summary: bool,
    tone: ProviderUsageTone,
}

fn reported_window(spec: ReportedWindow<'_>) -> ProviderUsageWindow {
    let duration = spec
        .duration_seconds
        .filter(|value| value.is_finite() && *value > 0.0);
    let (name_id, name_label, name_short) = match duration {
        Some(seconds) => duration_name(seconds),
        None => (
            spec.unknown.0.into(),
            spec.unknown.1.into(),
            spec.unknown.2.into(),
        ),
    };
    let (id, label, short_label) = match spec.scope {
        Some((scope_id, scope_label)) => (
            format!("{scope_id}:{name_id}"),
            format!("{scope_label} · {name_label}"),
            if name_short.is_empty() {
                scope_label.to_string()
            } else {
                format!("{scope_label} {name_short}")
            },
        ),
        None => (name_id, name_label, name_short),
    };
    ProviderUsageWindow {
        id,
        label,
        short_label: Some(short_label),
        summary: spec.summary.then_some(true),
        used_pct: spec.used_pct.and_then(super::number_from_f64),
        remaining_pct: spec
            .used_pct
            .map(|used| (100.0 - used).max(0.0))
            .and_then(super::number_from_f64),
        resets_at: spec.resets_at,
        duration_seconds: duration.and_then(super::number_from_f64),
        runs_out_at: None,
        shortfall_pct: None,
        tone: Some(spec.tone),
    }
}

fn slot_windows(
    object: Option<&Map<String, Value>>,
    scope: Option<(&str, &str)>,
    summary: bool,
) -> Vec<ProviderUsageWindow> {
    let Some(object) = object else {
        return Vec::new();
    };
    let mut windows = Vec::new();
    for (slot, field) in [
        ("primary", "primary_window"),
        ("secondary", "secondary_window"),
    ] {
        let Some(value) = object.get(field).and_then(Value::as_object) else {
            continue;
        };
        // A null or missing percentage is not a usable window.
        let Some(used_percent) = value.get("used_percent").and_then(simple_number) else {
            continue;
        };
        let duration_seconds = value.get("limit_window_seconds").and_then(simple_number);
        let resets_at = value
            .get("reset_at")
            .and_then(simple_number)
            .map(|seconds| super::iso_from_ms((seconds * 1000.0) as i64));
        let primary = slot == "primary";
        let unknown = if primary {
            ("unknown_primary", "Primary limit", "")
        } else {
            ("unknown_secondary", "Secondary limit", "")
        };
        windows.push(reported_window(ReportedWindow {
            duration_seconds,
            scope,
            unknown,
            used_pct: Some(used_percent),
            resets_at,
            summary,
            tone: tone_from_used(Some(used_percent)),
        }));
    }
    windows
}

fn spend_identity(
    unit: Option<&str>,
) -> Option<(
    &'static str,
    &'static str,
    &'static str,
    ProviderUsageBalanceUnit,
)> {
    match unit?.trim().to_ascii_lowercase().as_str() {
        "credit" | "credits" => Some((
            "individual_limit_credits",
            "Spend credits",
            "spend",
            ProviderUsageBalanceUnit::Credits,
        )),
        "usd" => Some((
            "individual_limit_usd",
            "Spend limit",
            "spend",
            ProviderUsageBalanceUnit::Usd,
        )),
        _ => None,
    }
}

fn report_from_usage(value: &Value) -> Result<UsageEntryReport, String> {
    let object = value
        .as_object()
        .ok_or_else(|| "Codex usage response is invalid".to_string())?;
    let mut windows = slot_windows(
        object.get("rate_limit").and_then(Value::as_object),
        None,
        true,
    );
    if let Some(additional) = object
        .get("additional_rate_limits")
        .and_then(Value::as_array)
    {
        for entry in additional {
            let Some(entry) = entry.as_object() else {
                continue;
            };
            let identity = entry
                .get("metered_feature")
                .and_then(Value::as_str)
                .filter(|value| !value.is_empty())
                .or_else(|| {
                    entry
                        .get("limit_name")
                        .and_then(Value::as_str)
                        .filter(|value| !value.is_empty())
                });
            let Some(identity) = identity else {
                continue;
            };
            let label = entry
                .get("limit_name")
                .and_then(Value::as_str)
                .filter(|value| !value.is_empty())
                .unwrap_or(identity);
            let scope_id = format!("limit:{}", percent_encode(identity));
            let rate_limit = entry.get("rate_limit").and_then(Value::as_object);
            windows.extend(slot_windows(
                rate_limit,
                Some((scope_id.as_str(), label)),
                false,
            ));
        }
    }
    let individual = object
        .get("spend_control")
        .and_then(Value::as_object)
        .and_then(|spend| spend.get("individual_limit"))
        .and_then(Value::as_object);
    if let Some(limit) = individual {
        let used_percent = limit.get("used_percent").and_then(simple_number);
        let remaining_percent = limit.get("remaining_percent").and_then(simple_number);
        let used_pct =
            used_percent.or_else(|| remaining_percent.map(|remaining| 100.0 - remaining));
        if let Some(used_pct) = used_pct {
            windows.push(ProviderUsageWindow {
                id: "individual_limit".into(),
                label: "Individual spend limit".into(),
                short_label: None,
                summary: Some(true),
                used_pct: super::number_from_f64(used_pct),
                remaining_pct: super::number_from_f64(
                    remaining_percent.unwrap_or_else(|| (100.0 - used_pct).max(0.0)),
                ),
                resets_at: limit
                    .get("reset_at")
                    .and_then(simple_number)
                    .map(|seconds| super::iso_from_ms((seconds * 1000.0) as i64)),
                duration_seconds: None,
                runs_out_at: None,
                shortfall_pct: None,
                tone: Some(tone_from_used(Some(used_pct))),
            });
        }
    }
    windows.extend(slot_windows(
        object
            .get("code_review_rate_limit")
            .and_then(Value::as_object),
        Some(("code_review", "Code review")),
        false,
    ));
    let mut balances: Vec<ProviderUsageBalance> = Vec::new();
    if let Some(balance) = object
        .get("credits")
        .and_then(Value::as_object)
        .and_then(|credits| credits.get("balance"))
        .and_then(simple_number)
    {
        balances.push(ProviderUsageBalance {
            id: "credits".into(),
            label: "Credits".into(),
            short_label: Some("cr".into()),
            used: None,
            remaining: super::number_from_f64(balance),
            limit: None,
            unit: ProviderUsageBalanceUnit::Credits,
            resets_at: None,
            tone: Some(if balance <= 0.0 {
                ProviderUsageTone::Danger
            } else {
                ProviderUsageTone::Ok
            }),
        });
    }
    if let Some(limit) = individual {
        if let Some((id, label, short, unit)) =
            spend_identity(limit.get("unit").and_then(Value::as_str))
        {
            let used = limit.get("used").and_then(simple_number);
            let cap = limit.get("limit").and_then(simple_number);
            let remaining = limit
                .get("remaining")
                .and_then(simple_number)
                .or_else(|| used.zip(cap).map(|(used, cap)| (cap - used).max(0.0)));
            if used.is_some() || cap.is_some() || remaining.is_some() {
                let pct = used
                    .zip(cap)
                    .and_then(|(used, cap)| (cap > 0.0).then_some((used / cap) * 100.0));
                balances.push(ProviderUsageBalance {
                    id: id.into(),
                    label: label.into(),
                    short_label: Some(short.into()),
                    used: used.and_then(super::number_from_f64),
                    remaining: remaining.and_then(super::number_from_f64),
                    limit: cap.and_then(super::number_from_f64),
                    unit,
                    resets_at: None,
                    tone: Some(tone_from_used(pct)),
                });
            }
        }
    }
    let plan_label = object
        .get("plan_type")
        .and_then(Value::as_str)
        .map(str::to_string);
    Ok(super::available_report(
        plan_label,
        windows,
        Some(balances),
        Some(Vec::new()),
    ))
}

pub(super) fn route_matches(route: &SourceRoute, overrides: Option<&EnvOverrides>) -> bool {
    match route {
        SourceRoute::Codex { path, .. } => {
            let primary = codex_home(overrides)
                .join("auth.json")
                .to_string_lossy()
                .into_owned();
            let secondary = home_dir_scoped(overrides)
                .join(".codex")
                .join("auth.json")
                .to_string_lossy()
                .into_owned();
            *path == primary || *path == secondary
        }
        SourceRoute::OpenCode { path, .. } => *path == opencode_auth_file(overrides),
        SourceRoute::Pi { path, .. } => *path == pi_auth_path_scoped(overrides),
    }
}

pub(super) fn fetch(
    route: &SourceRoute,
    _inner: &RegistryInner,
    deadline: Instant,
) -> Result<UsageEntryReport, String> {
    let auth =
        read_route_auth(route).ok_or_else(|| "Codex login store no longer exists".to_string())?;
    let (key, _label) = account_identity(&auth, route);
    if let Some(expected) = route.account_key()
        && key != expected
    {
        return Err(
            "This Codex login now belongs to a different account. Refresh the usage list.".into(),
        );
    }
    let refreshed_by = route.store();
    let now_ms = super::clock_ms();
    if let Some(expires) = auth.expires
        && expires <= now_ms
    {
        return Ok(UsageEntryReport::Unavailable(UnavailableReportData {
            problem: UsageProblem::Expired {
                expires_at: super::iso_from_ms(expires),
                refreshed_by: Some(refreshed_by.to_string()),
            },
        }));
    }
    let base = base_url("CODEX", DEFAULT_BASE);
    let url = format!("{base}/backend-api/wham/usage");
    let mut headers = vec![
        ("Authorization", format!("Bearer {}", auth.token)),
        (
            "User-Agent",
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7)".to_string(),
        ),
    ];
    if let Some(account_id) = &auth.account_id {
        headers.push(("ChatGPT-Account-Id", account_id.clone()));
    }
    let timeout = super::remaining_budget(deadline, Duration::from_secs(15))?;
    let response = super::http::get(&url, &headers, timeout)?;
    if response.status == 401 || response.status == 403 {
        return Ok(UsageEntryReport::Unavailable(UnavailableReportData {
            problem: UsageProblem::Rejected {
                status: i64::from(response.status),
                refreshed_by: Some(refreshed_by.to_string()),
            },
        }));
    }
    if response.status != 200 {
        return Err(format!("Codex usage API returned {}", response.status));
    }
    if response.body.trim_start().starts_with('<') {
        return Err("Codex usage API returned HTML".into());
    }
    let value: Value = serde_json::from_str(&response.body)
        .map_err(|_| "Codex usage response is invalid".to_string())?;
    report_from_usage(&value)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn report_parser_skips_null_windows_and_keeps_credits() {
        let report = report_from_usage(&json!({
            "plan_type": "plus",
            "rate_limit": {
                "primary_window": {"used_percent": 24, "limit_window_seconds": 18000},
                "secondary_window": {"used_percent": null}
            },
            "spend_control": null,
            "credits": {"balance": "42.5"}
        }))
        .unwrap();
        let UsageEntryReport::Available(data) = report else {
            panic!("available");
        };
        assert_eq!(data.windows.len(), 1);
        assert_eq!(data.windows[0].id, "five_hour");
        assert_eq!(
            super::super::number_to_f64(data.windows[0].used_pct.as_ref()),
            Some(24.0)
        );
        assert_eq!(
            data.balances.unwrap()[0]
                .remaining
                .as_ref()
                .and_then(serde_json::Number::as_f64),
            Some(42.5)
        );
    }

    #[test]
    fn route_matches_secondary_home_codex_auth() {
        let root = std::env::temp_dir();
        let path = root.join(".codex").join("auth.json");
        let mut overrides = EnvOverrides::new();
        overrides.insert("HOME".into(), root.to_string_lossy().into_owned());
        overrides.insert(
            "CODEX_HOME".into(),
            root.join("custom-codex").to_string_lossy().into_owned(),
        );
        match &path {
            _ => {}
        }
        let route = SourceRoute::Codex {
            path: path.to_string_lossy().into_owned(),
            account_key: None,
        };
        assert!(route_matches(&route, Some(&overrides)));
        let primary = SourceRoute::Codex {
            path: root
                .join("custom-codex")
                .join("auth.json")
                .to_string_lossy()
                .into_owned(),
            account_key: None,
        };
        assert!(route_matches(&primary, Some(&overrides)));
    }
}
