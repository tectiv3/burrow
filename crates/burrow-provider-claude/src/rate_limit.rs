//! Claude's live `rate_limit_event` payload, in the Claude usage source's
//! canonical window vocabulary.

use serde_json::{Value, json};

struct Spec {
    id: &'static str,
    label: &'static str,
    short_label: &'static str,
    duration_seconds: u64,
}

fn spec(name: &str) -> Option<Spec> {
    match name {
        "five_hour" => Some(Spec {
            id: "five_hour",
            label: "Session",
            short_label: "5h",
            duration_seconds: 5 * 3600,
        }),
        "seven_day" => Some(Spec {
            id: "weekly",
            label: "Weekly",
            short_label: "wk",
            duration_seconds: 7 * 86400,
        }),
        _ => None,
    }
}

fn number(value: f64) -> Value {
    if value.fract() == 0.0 {
        json!(value as i64)
    } else {
        json!(value)
    }
}

fn tone(used_pct: f64) -> &'static str {
    if used_pct > 90.0 {
        "danger"
    } else if used_pct >= 70.0 {
        "warning"
    } else {
        "ok"
    }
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

fn observed_window(spec: &Spec, utilization: f64, resets_at: Option<f64>) -> Value {
    let used_pct = (utilization * 10_000.0).round() / 100.0;
    let remaining_pct = (100.0 - used_pct).max(0.0);
    json!({
        "id": spec.id,
        "label": spec.label,
        "shortLabel": spec.short_label,
        "summary": true,
        "usedPct": number(used_pct),
        "remainingPct": number(remaining_pct),
        "durationSeconds": spec.duration_seconds,
        "resetsAt": resets_at.map(|seconds| iso_from_ms((seconds * 1000.0) as i64)),
        "tone": tone(used_pct),
    })
}

/// The usage windows a `rate_limit_event`'s `rate_limit_info` carries.
/// `None` when it is not an object, empty when it names no utilization.
pub fn read_claude_rate_limit_usage(info: &Value) -> Option<Vec<Value>> {
    let object = info.as_object()?;
    let mut windows: Vec<(String, Value)> = Vec::new();
    if let Some(unified) = object.get("unifiedWindows").and_then(Value::as_object) {
        for (name, raw) in unified {
            let Some(spec) = spec(name) else { continue };
            let Some(raw) = raw.as_object() else {
                continue;
            };
            let Some(utilization) = raw.get("utilization").and_then(Value::as_f64) else {
                continue;
            };
            if !utilization.is_finite() {
                continue;
            }
            let resets_at = raw
                .get("resetsAt")
                .and_then(Value::as_f64)
                .filter(|value| value.is_finite());
            windows.push((
                spec.id.to_string(),
                observed_window(&spec, utilization, resets_at),
            ));
        }
    }
    let rate_limit_type = object.get("rateLimitType").and_then(Value::as_str);
    if let Some(spec) = rate_limit_type.and_then(spec) {
        let utilization = object.get("utilization").and_then(Value::as_f64);
        if let Some(utilization) = utilization.filter(|value| value.is_finite())
            && !windows.iter().any(|(id, _)| id == spec.id)
        {
            let resets_at = object
                .get("resetsAt")
                .and_then(Value::as_f64)
                .filter(|value| value.is_finite());
            windows.push((
                spec.id.to_string(),
                observed_window(&spec, utilization, resets_at),
            ));
        }
    }
    Some(windows.into_iter().map(|(_, window)| window).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_five_hour_and_seven_day_from_unified_windows() {
        let windows = read_claude_rate_limit_usage(&json!({
            "status": "allowed_warning",
            "rateLimitType": "seven_day",
            "utilization": 0.9,
            "resetsAt": 1795917600,
            "unifiedWindows": {
                "five_hour": {"utilization": 0.73, "resetsAt": 1795725600, "status": "allowed"},
                "seven_day": {"utilization": 0.9, "resetsAt": 1795917600, "status": "allowed_warning"}
            }
        }))
        .unwrap();
        assert_eq!(
            windows,
            vec![
                json!({
                    "id": "five_hour", "label": "Session", "shortLabel": "5h", "summary": true,
                    "usedPct": 73, "remainingPct": 27, "durationSeconds": 18_000,
                    "resetsAt": "2026-11-26T20:40:00.000Z", "tone": "warning"
                }),
                json!({
                    "id": "weekly", "label": "Weekly", "shortLabel": "wk", "summary": true,
                    "usedPct": 90, "remainingPct": 10, "durationSeconds": 604_800,
                    "resetsAt": "2026-11-29T02:00:00.000Z", "tone": "warning"
                }),
            ]
        );
    }

    #[test]
    fn falls_back_to_the_named_window() {
        let windows = read_claude_rate_limit_usage(&json!({
            "status": "allowed",
            "rateLimitType": "five_hour",
            "utilization": 0.07,
            "resetsAt": 1795725600,
            "unifiedWindows": {"five_hour": "unexpected", "seven_day": {"utilization": "high"}}
        }))
        .unwrap();
        assert_eq!(
            windows,
            vec![json!({
                "id": "five_hour", "label": "Session", "shortLabel": "5h", "summary": true,
                "usedPct": 7, "remainingPct": 93, "durationSeconds": 18_000,
                "resetsAt": "2026-11-26T20:40:00.000Z", "tone": "ok"
            })]
        );
    }

    #[test]
    fn ignores_unmapped_windows_and_non_objects() {
        assert_eq!(
            read_claude_rate_limit_usage(&json!({
                "status": "allowed",
                "rateLimitType": "seven_day_opus",
                "utilization": 0.5,
                "unifiedWindows": {"overage": {"utilization": 0.2}}
            })),
            Some(vec![])
        );
        assert_eq!(read_claude_rate_limit_usage(&Value::Null), None);
        assert_eq!(
            read_claude_rate_limit_usage(&json!({"status": "allowed"})),
            Some(vec![])
        );
    }
}
