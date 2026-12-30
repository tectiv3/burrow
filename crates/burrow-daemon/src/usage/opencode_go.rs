//! The OpenCode Go usage source: OpenCode's auth.json, Pi's auth.json entries,
//! Console go status with the zen usage API as fallback.

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use burrow_protocol::usage::{
    ProviderUsageTone, ProviderUsageWindow, UnavailableReportData, UsageEntryReport, UsageProblem,
};
use serde_json::{Value, json};

use super::{
    Account, EnvOverrides, Login, RegistryInner, Route, Scope, base_url, env_nonempty_scoped,
    home_dir_scoped, is_control_free, pi_auth_path_scoped, resolve_path, sha256_hex,
    tone_from_used,
};

pub(super) const SOURCE_ID: &str = "opencode-go";
pub(super) const SOURCE_LABEL: &str = "OpenCode Go";
pub(super) const PROVIDERS: &[&str] = &["opencode", "pi"];

const DEFAULT_BASE: &str = "https://opencode.ai";
const GO_PRODUCTS: &[&str] = &["go", "go-plus", "go-teams"];

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SourceRoute {
    OpenCode { auth_file: String },
    Pi { auth_file: String, entry: String },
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

fn read_opencode_key(path: &Path) -> Option<String> {
    let text = std::fs::read_to_string(path).ok()?;
    let value: Value = serde_json::from_str(&text).ok()?;
    let entry = value.get("opencode-go")?.as_object()?;
    if entry.get("type").and_then(Value::as_str) != Some("api") {
        return None;
    }
    let key = entry.get("key").and_then(Value::as_str)?.trim();
    (!key.is_empty()).then(|| key.to_string())
}

fn discover_opencode(overrides: Option<&EnvOverrides>) -> Vec<Account> {
    let path = opencode_auth_file(overrides);
    if read_opencode_key(Path::new(&path)).is_none() {
        return Vec::new();
    }
    vec![Account {
        source_id: SOURCE_ID,
        key: sha256_hex(&path),
        label: None,
        logins: vec![Login {
            harness: "opencode".into(),
            provider: "opencode".into(),
            route: Route::OpenCodeGo(SourceRoute::OpenCode { auth_file: path }),
        }],
    }]
}

struct PiEntry {
    entry: String,
    label: String,
    credential_key: String,
}

fn read_pi_entries(auth_file: &Path) -> Vec<PiEntry> {
    let Ok(text) = std::fs::read_to_string(auth_file) else {
        return Vec::new();
    };
    let Ok(value) = serde_json::from_str::<Value>(&text) else {
        return Vec::new();
    };
    let Some(record) = value.as_object() else {
        return Vec::new();
    };
    let mut names: Vec<&String> = record
        .keys()
        .filter(|name| name.as_str() == "opencode-go" || name.starts_with("opencode-go-"))
        .collect();
    names.sort_by(|a, b| {
        if a.as_str() == "opencode-go" && b.as_str() == "opencode-go" {
            std::cmp::Ordering::Equal
        } else if a.as_str() == "opencode-go" {
            std::cmp::Ordering::Less
        } else if b.as_str() == "opencode-go" {
            std::cmp::Ordering::Greater
        } else {
            a.cmp(b)
        }
    });
    let mut entries = Vec::new();
    for entry in names {
        let Some(fields) = record[entry].as_object() else {
            continue;
        };
        if fields.get("type").and_then(Value::as_str) != Some("api_key") {
            continue;
        }
        let Some(key) = fields.get("key").and_then(Value::as_str) else {
            continue;
        };
        if !is_control_free(key) {
            continue;
        }
        let key = key.trim();
        if key.is_empty() {
            continue;
        }
        let label = fields
            .get("label")
            .and_then(Value::as_str)
            .filter(|label| is_control_free(label))
            .map(str::trim)
            .filter(|label| !label.is_empty())
            .unwrap_or(entry.as_str())
            .to_string();
        entries.push(PiEntry {
            entry: entry.clone(),
            label,
            credential_key: key.to_string(),
        });
    }
    entries
}

fn discover_pi(overrides: Option<&EnvOverrides>) -> Vec<Account> {
    let auth_file = pi_auth_path_scoped(overrides);
    let resolved_file = resolve_path(Path::new(&auth_file));
    read_pi_entries(Path::new(&auth_file))
        .into_iter()
        .map(|entry| {
            let account_key = sha256_hex(
                &serde_json::to_string(&json!([
                    resolved_file.to_string_lossy(),
                    entry.entry.as_str()
                ]))
                .unwrap_or_default(),
            );
            Account {
                source_id: SOURCE_ID,
                key: account_key,
                label: Some(entry.label),
                logins: vec![Login {
                    harness: "pi".into(),
                    provider: "pi".into(),
                    route: Route::OpenCodeGo(SourceRoute::Pi {
                        auth_file: resolved_file.to_string_lossy().into_owned(),
                        entry: entry.entry,
                    }),
                }],
            }
        })
        .collect()
}

pub(super) fn discover(
    scope: &Scope,
    overrides: Option<&EnvOverrides>,
    _inner: &RegistryInner,
) -> Vec<Account> {
    match scope {
        Scope::Host => {
            let opencode = discover_opencode(overrides);
            if !opencode.is_empty() {
                opencode
            } else {
                discover_pi(overrides)
            }
        }
        Scope::Agent { provider, model } => {
            if provider != "opencode" && provider != "pi" {
                return Vec::new();
            }
            // Fork session discovery only routes unset/non-opencode-go models
            // to the other usage sources; OpenCode Go needs an explicit model.
            if !model
                .as_deref()
                .is_some_and(|model| model.starts_with("opencode-go/"))
            {
                return Vec::new();
            }
            if provider == "pi" {
                discover_pi(overrides)
            } else {
                discover_opencode(overrides)
            }
        }
    }
}

fn amount(value: Option<&Value>) -> Option<f64> {
    match value? {
        Value::Number(number) => number.as_f64().filter(|value| value.is_finite()),
        Value::String(text) => text
            .trim()
            .parse::<f64>()
            .ok()
            .filter(|value| value.is_finite()),
        _ => None,
    }
}

fn named_window(
    id: &str,
    label: &str,
    short_label: &str,
    used_pct: f64,
    resets_at: Option<String>,
    tone: ProviderUsageTone,
) -> ProviderUsageWindow {
    ProviderUsageWindow {
        id: id.to_string(),
        label: label.to_string(),
        short_label: Some(short_label.to_string()),
        summary: None,
        used_pct: super::number_from_f64(used_pct),
        remaining_pct: super::number_from_f64((100.0 - used_pct).max(0.0)),
        resets_at,
        duration_seconds: None,
        runs_out_at: None,
        shortfall_pct: None,
        tone: Some(tone),
    }
}

fn read_console_response(body: &str) -> Result<UsageEntryReport, String> {
    let value: Value = serde_json::from_str(body).map_err(|_| "invalid JSON".to_string())?;
    let product = value.get("product").and_then(Value::as_str);
    let access = value.get("access").and_then(Value::as_object);
    if !product.is_some_and(|product| GO_PRODUCTS.contains(&product)) || access.is_none() {
        return Ok(UsageEntryReport::Unavailable(UnavailableReportData {
            problem: UsageProblem::NoQuota {
                detail: "No active OpenCode Go subscription".into(),
            },
        }));
    }
    let meters = access
        .and_then(|access| access.get("meters"))
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let specs = [
        ("fiveHour", "rolling", "Rolling", ""),
        ("week", "weekly", "Weekly", "wk"),
        ("month", "monthly", "Monthly", "mo"),
    ];
    let mut windows = Vec::new();
    for (meter, id, label, short_label) in specs {
        let Some(raw) = meters.get(meter).and_then(Value::as_object) else {
            continue;
        };
        let Some(limit) = amount(raw.get("limitMicroCents")) else {
            continue;
        };
        let Some(used) = amount(raw.get("usedMicroCents")) else {
            continue;
        };
        if !(limit > 0.0) || used < 0.0 {
            continue;
        }
        let used_pct = ((used / limit) * 100.0).min(100.0);
        windows.push(named_window(
            id,
            label,
            short_label,
            used_pct,
            super::valid_iso_value(raw.get("resetsAt")),
            tone_from_used(Some(used_pct)),
        ));
    }
    if windows.is_empty() {
        return Err("OpenCode Console Go status has no readable meters".into());
    }
    Ok(super::available_report(
        Some("Go".into()),
        windows,
        None,
        None,
    ))
}

fn read_zen_usage(body: &str) -> Result<UsageEntryReport, String> {
    let value: Value = serde_json::from_str(body)
        .map_err(|_| "OpenCode Go usage API returned invalid JSON".to_string())?;
    let usage = value
        .get("usage")
        .and_then(Value::as_object)
        .ok_or_else(|| "OpenCode Go usage API returned an invalid response".to_string())?;
    let specs = [
        ("rolling", "rolling", "Rolling", ""),
        ("weekly", "weekly", "Weekly", "wk"),
        ("monthly", "monthly", "Monthly", "mo"),
    ];
    let mut windows = Vec::new();
    for (field, id, label, short_label) in specs {
        let entry = usage
            .get(field)
            .and_then(Value::as_object)
            .ok_or_else(|| "OpenCode Go usage API returned an invalid response".to_string())?;
        let status = entry
            .get("status")
            .and_then(Value::as_str)
            .ok_or_else(|| "OpenCode Go usage API returned an invalid response".to_string())?;
        let percent = entry
            .get("percent")
            .and_then(Value::as_f64)
            .filter(|value| value.is_finite())
            .ok_or_else(|| "OpenCode Go usage API returned an invalid response".to_string())?;
        let resets_at = super::valid_iso_value(entry.get("resetsAt"));
        let tone = if status != "ok" {
            ProviderUsageTone::Danger
        } else {
            tone_from_used(Some(percent))
        };
        windows.push(named_window(
            id,
            label,
            short_label,
            percent,
            resets_at,
            tone,
        ));
    }
    Ok(super::available_report(
        Some("Go".into()),
        windows,
        None,
        None,
    ))
}

fn fetch_key(key: &str, refreshed_by: &str, deadline: Instant) -> Result<UsageEntryReport, String> {
    let base = base_url("OPENCODE_GO", DEFAULT_BASE);
    let console_url = format!("{base}/console/api/go/status");
    let headers = [("Authorization", format!("Bearer {key}"))];
    let console_timeout = super::remaining_budget(deadline, Duration::from_secs(3))?;
    if let Ok(response) = super::http::get(&console_url, &headers, console_timeout)
        && response.status == 200
        && let Ok(report) = read_console_response(&response.body)
        && matches!(report, UsageEntryReport::Available(_))
    {
        return Ok(report);
    }
    let usage_url = format!("{base}/zen/go/v1/usage");
    let timeout = super::remaining_budget(deadline, Duration::from_secs(15))?;
    let response = super::http::get(&usage_url, &headers, timeout)?;
    if response.status == 401 || response.status == 403 {
        return Ok(UsageEntryReport::Unavailable(UnavailableReportData {
            problem: UsageProblem::Rejected {
                status: i64::from(response.status),
                refreshed_by: Some(refreshed_by.to_string()),
            },
        }));
    }
    if response.status != 200 {
        return Err(format!(
            "OpenCode Go usage API returned {}",
            response.status
        ));
    }
    read_zen_usage(&response.body)
}

pub(super) fn route_matches(route: &SourceRoute, overrides: Option<&EnvOverrides>) -> bool {
    match route {
        SourceRoute::OpenCode { auth_file } => *auth_file == opencode_auth_file(overrides),
        SourceRoute::Pi { auth_file, .. } => {
            let expected = pi_auth_path_scoped(overrides);
            *auth_file == resolve_path(Path::new(&expected)).to_string_lossy()
        }
    }
}

pub(super) fn fetch(
    route: &SourceRoute,
    _inner: &RegistryInner,
    deadline: Instant,
) -> Result<UsageEntryReport, String> {
    match route {
        SourceRoute::OpenCode { auth_file } => {
            let key = read_opencode_key(Path::new(auth_file))
                .ok_or_else(|| "OpenCode Go login no longer exists".to_string())?;
            fetch_key(&key, "opencode", deadline)
        }
        SourceRoute::Pi { auth_file, entry } => {
            let found = read_pi_entries(Path::new(auth_file))
                .into_iter()
                .find(|candidate| candidate.entry == *entry)
                .ok_or_else(|| "Pi OpenCode Go login no longer exists".to_string())?;
            fetch_key(&found.credential_key, "pi", deadline)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn console_status_maps_micro_cents_to_the_three_go_windows() {
        let report = read_console_response(
            &json!({
                "product": "go-plus",
                "access": {"meters": {
                    "fiveHour": {"limitMicroCents": 500, "usedMicroCents": 125, "resetsAt": "2026-11-26T20:40:00.000Z"},
                    "week": {"limitMicroCents": "1000", "usedMicroCents": "700", "resetsAt": "2026-11-29T02:00:00.000Z"},
                    "month": {"limitMicroCents": 2000, "usedMicroCents": 4000, "resetsAt": "2026-12-01T00:00:00.000Z"}
                }}
            })
            .to_string(),
        )
        .unwrap();
        let UsageEntryReport::Available(data) = report else {
            panic!("available");
        };
        assert_eq!(data.plan_label.as_deref(), Some("Go"));
        assert_eq!(
            data.windows
                .iter()
                .map(|w| (
                    w.id.as_str(),
                    w.short_label.as_deref(),
                    super::super::number_to_f64(w.used_pct.as_ref()),
                    w.tone,
                ))
                .collect::<Vec<_>>(),
            vec![
                ("rolling", Some(""), Some(25.0), Some(ProviderUsageTone::Ok)),
                (
                    "weekly",
                    Some("wk"),
                    Some(70.0),
                    Some(ProviderUsageTone::Warning)
                ),
                (
                    "monthly",
                    Some("mo"),
                    Some(100.0),
                    Some(ProviderUsageTone::Danger)
                ),
            ]
        );
    }

    #[test]
    fn console_status_without_go_product_is_no_quota() {
        let report = read_console_response(
            &json!({"product": "free", "access": {"meters": {}}}).to_string(),
        )
        .unwrap();
        assert!(matches!(
            report,
            UsageEntryReport::Unavailable(UnavailableReportData {
                problem: UsageProblem::NoQuota { .. }
            })
        ));
    }
}
