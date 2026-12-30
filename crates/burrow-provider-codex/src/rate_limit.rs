//! Codex's live `account/rateLimits/updated` snapshot, in the Codex usage
//! source's canonical window and balance vocabulary.

use serde_json::{Map, Value, json};

fn number(value: f64) -> Value {
    if value.fract() == 0.0 {
        json!(value as i64)
    } else {
        json!(value)
    }
}

fn tone_from_used(used: Option<f64>) -> &'static str {
    match used {
        Some(used) if used > 90.0 => "danger",
        Some(used) if used >= 70.0 => "warning",
        Some(_) => "ok",
        None => "default",
    }
}

fn balance_tone(remaining: f64) -> &'static str {
    if remaining <= 0.0 { "danger" } else { "ok" }
}

fn iso_from_ms(ms: i64) -> String {
    let format = time::macros::format_description!(
        "[year]-[month]-[day]T[hour]:[minute]:[second].[subsecond digits:3]Z"
    );
    time::OffsetDateTime::from_unix_timestamp_nanos(i128::from(ms) * 1_000_000)
        .ok()
        .map(|at| {
            at.to_offset(time::UtcOffset::UTC)
                .format(&format)
                .unwrap_or_default()
        })
        .unwrap_or_default()
}

fn iso_from_seconds(seconds: Option<f64>) -> Option<String> {
    seconds.map(|seconds| iso_from_ms((seconds * 1000.0) as i64))
}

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

fn finite(value: Option<&Value>) -> Option<f64> {
    value
        .and_then(Value::as_f64)
        .filter(|value| value.is_finite())
}

fn duration_window_name(seconds: f64) -> (String, String, String) {
    if seconds == 604_800.0 {
        return ("weekly".into(), "Weekly".into(), "wk".into());
    }
    let id = if seconds == 18_000.0 {
        "five_hour".into()
    } else {
        format!("{}s", number(seconds))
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
    let amount = seconds / size;
    let amount = if amount.fract() == 0.0 {
        format!("{}", amount as i64)
    } else {
        format!("{amount}")
    };
    (id, format!("{amount}-{name}"), format!("{amount}{short}"))
}

fn scope_window(
    duration_seconds: Option<f64>,
    scope: Option<(&str, &str)>,
    unknown: (&str, &str, &str),
    used_pct: f64,
    resets_at: Option<f64>,
) -> Value {
    let duration = duration_seconds.filter(|value| value.is_finite() && *value > 0.0);
    let (name_id, name_label, name_short) = match duration {
        Some(seconds) => duration_window_name(seconds),
        None => (unknown.0.into(), unknown.1.into(), unknown.2.into()),
    };
    let (id, label, short_label) = match scope {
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
    let mut window = Map::new();
    window.insert("id".into(), id.into());
    window.insert("label".into(), label.into());
    window.insert("shortLabel".into(), short_label.into());
    window.insert("usedPct".into(), number(used_pct));
    window.insert("remainingPct".into(), number((100.0 - used_pct).max(0.0)));
    window.insert("resetsAt".into(), iso_from_seconds(resets_at).into());
    if let Some(seconds) = duration {
        window.insert("durationSeconds".into(), number(seconds));
    }
    window.insert("tone".into(), tone_from_used(Some(used_pct)).into());
    Value::Object(window)
}

fn read_slot_windows(
    snapshot: &Map<String, Value>,
    scope: Option<(&str, &str)>,
    summary: bool,
) -> Vec<Value> {
    let mut windows = Vec::new();
    for (slot, field) in [("primary", "primary"), ("secondary", "secondary")] {
        let Some(raw) = snapshot.get(field).and_then(Value::as_object) else {
            continue;
        };
        let Some(used_pct) = finite(raw.get("usedPercent")) else {
            continue;
        };
        let minutes = finite(raw.get("windowDurationMins"));
        let duration_seconds = minutes.map(|minutes| minutes * 60.0);
        let resets_at = finite(raw.get("resetsAt"));
        let primary = slot == "primary";
        let unknown = if primary {
            ("unknown_primary", "Primary limit", "")
        } else {
            ("unknown_secondary", "Secondary limit", "")
        };
        let mut window = scope_window(duration_seconds, scope, unknown, used_pct, resets_at);
        if summary && let Some(object) = window.as_object_mut() {
            object.insert("summary".into(), true.into());
        }
        windows.push(window);
    }
    windows
}

fn read_individual_limit(raw: Option<&Value>) -> Option<Value> {
    let object = raw?.as_object()?;
    let used_percent = finite(object.get("usedPercent"));
    let remaining_percent = finite(object.get("remainingPercent"));
    let used_pct = used_percent
        .or_else(|| remaining_percent.map(|remaining| (100.0 - remaining).clamp(0.0, 100.0)))?;
    let remaining_pct = remaining_percent.unwrap_or((100.0 - used_pct).max(0.0));
    Some(json!({
        "id": "individual_limit",
        "label": "Individual spend limit",
        "summary": true,
        "usedPct": number(used_pct),
        "remainingPct": number(remaining_pct),
        "resetsAt": iso_from_seconds(finite(object.get("resetsAt"))),
        "tone": tone_from_used(Some(used_pct)),
    }))
}

fn read_credits(raw: Option<&Value>) -> Option<Value> {
    let object = raw?.as_object()?;
    let balance = match object.get("balance")? {
        Value::Number(number) => number.as_f64().filter(|value| value.is_finite())?,
        Value::String(text) => {
            let trimmed = text.trim();
            if trimmed.is_empty() {
                return None;
            }
            trimmed
                .parse::<f64>()
                .ok()
                .filter(|value| value.is_finite())?
        }
        _ => return None,
    };
    Some(json!({
        "id": "credits",
        "label": "Credits",
        "remaining": number(balance),
        "unit": "credits",
        "tone": balance_tone(balance),
    }))
}

/// Parses a Codex `account/rateLimits/updated` snapshot into the canonical
/// observation shape (`windows`, `balances`, optional `planLabel`). `None`
/// when the payload is not an object.
pub fn read_codex_rate_limit_usage(snapshot: &Value) -> Option<Value> {
    let object = snapshot.as_object()?;
    let limit_id = object
        .get("limitId")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let limit_name = object
        .get("limitName")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let is_default = limit_id.is_none_or(|id| id == "codex");
    let scope = if is_default {
        None
    } else {
        let id = limit_id.expect("non-default bucket has an id");
        Some((
            format!("limit:{}", percent_encode(id)),
            limit_name.unwrap_or(id).to_string(),
        ))
    };
    let scope_ref = scope
        .as_ref()
        .map(|(id, label)| (id.as_str(), label.as_str()));
    let mut windows = read_slot_windows(object, scope_ref, is_default);
    if let Some(individual) = read_individual_limit(object.get("individualLimit")) {
        windows.push(individual);
    }
    let balances: Vec<Value> = read_credits(object.get("credits")).into_iter().collect();
    let plan_label = object
        .get("planType")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let mut result = Map::new();
    result.insert("windows".into(), Value::Array(windows));
    result.insert("balances".into(), Value::Array(balances));
    if let Some(plan) = plan_label {
        result.insert("planLabel".into(), plan.into());
    }
    Some(Value::Object(result))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_primary_secondary_spend_credits_and_plan() {
        let observed = read_codex_rate_limit_usage(&json!({
            "limitId": "codex",
            "limitName": null,
            "planType": "pro",
            "primary": {"usedPercent": 24, "windowDurationMins": 300, "resetsAt": 1795725600},
            "secondary": {"usedPercent": 92, "windowDurationMins": 10080, "resetsAt": 1795917600},
            "individualLimit": {"limit": "100", "used": "15", "remainingPercent": 85, "resetsAt": 1796000000},
            "credits": {"hasCredits": true, "unlimited": false, "balance": "42.5"}
        }))
        .unwrap();
        assert_eq!(
            observed,
            json!({
                "planLabel": "pro",
                "windows": [
                    {
                        "id": "five_hour", "label": "5-hour", "shortLabel": "5h", "summary": true,
                        "usedPct": 24, "remainingPct": 76, "durationSeconds": 18_000,
                        "resetsAt": "2026-11-26T20:40:00.000Z", "tone": "ok"
                    },
                    {
                        "id": "weekly", "label": "Weekly", "shortLabel": "wk", "summary": true,
                        "usedPct": 92, "remainingPct": 8, "durationSeconds": 604_800,
                        "resetsAt": "2026-11-29T02:00:00.000Z", "tone": "danger"
                    },
                    {
                        "id": "individual_limit", "label": "Individual spend limit", "summary": true,
                        "usedPct": 15, "remainingPct": 85,
                        "resetsAt": "2026-11-30T00:53:20.000Z", "tone": "ok"
                    }
                ],
                "balances": [
                    {"id": "credits", "label": "Credits", "remaining": 42.5, "unit": "credits", "tone": "ok"}
                ]
            })
        );
    }

    #[test]
    fn scopes_non_default_limit_ids_without_summary() {
        let observed = read_codex_rate_limit_usage(&json!({
            "limitId": "codex_bengalfox",
            "limitName": "Codex Spark",
            "primary": {"usedPercent": 70, "windowDurationMins": 300, "resetsAt": null},
            "secondary": null
        }))
        .unwrap();
        assert_eq!(
            observed,
            json!({
                "windows": [{
                    "id": "limit:codex_bengalfox:five_hour",
                    "label": "Codex Spark · 5-hour",
                    "shortLabel": "Codex Spark 5h",
                    "usedPct": 70, "remainingPct": 30, "durationSeconds": 18_000,
                    "resetsAt": null, "tone": "warning"
                }],
                "balances": []
            })
        );
    }

    #[test]
    fn ignores_non_objects_and_empty_credit_strings() {
        assert_eq!(read_codex_rate_limit_usage(&Value::Null), None);
        let observed = read_codex_rate_limit_usage(&json!({
            "primary": {"usedPercent": 10, "windowDurationMins": null, "resetsAt": null},
            "secondary": "malformed",
            "credits": {"balance": "   "}
        }))
        .unwrap();
        assert_eq!(
            observed,
            json!({
                "windows": [{
                    "id": "unknown_primary", "label": "Primary limit", "shortLabel": "",
                    "summary": true, "usedPct": 10, "remainingPct": 90,
                    "resetsAt": null, "tone": "ok"
                }],
                "balances": []
            })
        );
    }
}
