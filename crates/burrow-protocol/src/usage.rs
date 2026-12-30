//! Provider usage: account usage reports (`usage.list_reports`), the legacy
//! flattened provider list (`provider.usage.list`), and the event emitted
//! when a cached report changes from a live observation.

use serde::{Deserialize, Serialize};
use serde_json::Number;

pub const LIST_REPORTS_REQUEST: &str = "usage.list_reports.request";
pub const LIST_REPORTS_UPDATE: &str = "usage.list_reports.update";
pub const LIST_REPORTS_RESPONSE: &str = "usage.list_reports.response";
pub const PROVIDER_USAGE_LIST_REQUEST: &str = "provider.usage.list.request";
pub const PROVIDER_USAGE_LIST_RESPONSE: &str = "provider.usage.list.response";
/// The event-subscription name for live report updates.
pub const USAGE_REPORT_CHANGED_EVENT: &str = "status.usage_report_changed";
/// The `status` value inside the `status` frame that carries an update.
pub const USAGE_REPORT_CHANGED_STATUS: &str = "usage_report_changed";

/// Every inbound request kind this module models.
pub const REQUEST_KINDS: &[&str] = &[LIST_REPORTS_REQUEST, PROVIDER_USAGE_LIST_REQUEST];

/// `usage.list_reports.request`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UsageListReportsRequest {
    pub request_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub report_ids: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub force_refresh: Option<bool>,
}

/// `provider.usage.list.request`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderUsageListRequest {
    pub request_id: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ProviderUsageStatus {
    Available,
    Unavailable,
    Error,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ProviderUsageTone {
    Default,
    Ok,
    Warning,
    Danger,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ProviderUsageBalanceUnit {
    Usd,
    Credits,
    Requests,
    Tokens,
}

/// `ProviderUsageWindowSchema`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderUsageWindow {
    pub id: String,
    pub label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub short_label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub used_pct: Option<Number>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remaining_pct: Option<Number>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resets_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_seconds: Option<Number>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runs_out_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shortfall_pct: Option<Number>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tone: Option<ProviderUsageTone>,
}

/// `ProviderUsageBalanceSchema`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderUsageBalance {
    pub id: String,
    pub label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub short_label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub used: Option<Number>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remaining: Option<Number>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<Number>,
    pub unit: ProviderUsageBalanceUnit,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resets_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tone: Option<ProviderUsageTone>,
}

/// `ProviderUsageDetailSchema`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderUsageDetail {
    pub id: String,
    pub label: String,
    pub value: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tone: Option<ProviderUsageTone>,
}

/// `ProviderUsageSchema` (one entry of the legacy `provider.usage.list`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderUsage {
    pub provider_id: String,
    pub display_name: String,
    pub status: ProviderUsageStatus,
    pub plan_label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fetched_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_refresh_at: Option<String>,
    pub windows: Vec<ProviderUsageWindow>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub balances: Option<Vec<ProviderUsageBalance>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<Vec<ProviderUsageDetail>>,
    pub error: Option<String>,
}

/// `provider.usage.list.response` payload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderUsageListResponse {
    pub request_id: String,
    pub fetched_at: String,
    pub providers: Vec<ProviderUsage>,
}

/// `UsageProblemSchema`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum UsageProblem {
    Expired {
        #[serde(rename = "expiresAt")]
        expires_at: String,
        #[serde(
            rename = "refreshedBy",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        refreshed_by: Option<String>,
    },
    Rejected {
        status: i64,
        #[serde(
            rename = "refreshedBy",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        refreshed_by: Option<String>,
    },
    NoQuota {
        detail: String,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AvailableReportData {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan_label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_at: Option<String>,
    pub windows: Vec<ProviderUsageWindow>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub balances: Option<Vec<ProviderUsageBalance>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<Vec<ProviderUsageDetail>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UnavailableReportData {
    pub problem: UsageProblem,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ErrorReportData {
    pub error: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_at: Option<String>,
}

/// `UsageReportSchema`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum UsageReport {
    Available(AvailableReportData),
    Unavailable(UnavailableReportData),
    Error(ErrorReportData),
}

/// The available report variant alone, as `lastSuccessful.report` holds it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum AvailableUsageReport {
    Available(AvailableReportData),
}

/// `UsageEntryReportSchema`: a report, or `not_fetched` for a manual
/// source nobody has refreshed since the daemon started.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum UsageEntryReport {
    Available(AvailableReportData),
    Unavailable(UnavailableReportData),
    Error(ErrorReportData),
    NotFetched,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum UsageRefresh {
    Automatic,
    Manual,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderInstanceRef {
    pub id: String,
    pub label: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UsageAccount {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UsageRefreshDeferred {
    pub reason: String,
    pub retry_at: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UsageLastSuccessful {
    pub fetched_at: String,
    pub report: AvailableUsageReport,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum UsageLoginErrorReport {
    Unavailable(UnavailableReportData),
    Error(ErrorReportData),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UsageLoginError {
    pub harness: String,
    pub report: UsageLoginErrorReport,
}

/// `UsageReportEntrySchema`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UsageReportEntry {
    pub id: String,
    pub account: UsageAccount,
    pub fetched_at: String,
    pub source_id: String,
    pub source_label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub icon: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_enabled: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_instances: Option<Vec<ProviderInstanceRef>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refresh: Option<UsageRefresh>,
    pub report: UsageEntryReport,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub successful_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refresh_deferred: Option<UsageRefreshDeferred>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_successful: Option<UsageLastSuccessful>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub login_errors: Option<Vec<UsageLoginError>>,
}

/// `usage.list_reports.update` payload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UsageListReportsUpdate {
    pub request_id: String,
    pub report: UsageReportEntry,
}

/// `usage.list_reports.response` payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UsageListReportsResponse {
    pub request_id: String,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UsageReportChangedKind {
    #[default]
    UsageReportChanged,
}

/// The `status` payload emitted on `status.usage_report_changed`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UsageReportChangedStatus {
    pub status: UsageReportChangedKind,
    pub report: UsageReportEntry,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn requests_parse_with_optional_fields() {
        let list: UsageListReportsRequest = serde_json::from_value(json!({
            "type": LIST_REPORTS_REQUEST, "requestId": "r1", "agentId": "a1",
            "reportIds": ["claude:main"], "forceRefresh": true,
        }))
        .unwrap();
        assert_eq!(list.agent_id.as_deref(), Some("a1"));
        assert_eq!(list.report_ids.unwrap(), vec!["claude:main"]);
        assert_eq!(list.force_refresh, Some(true));
        let bare: UsageListReportsRequest = serde_json::from_value(json!({
            "type": LIST_REPORTS_REQUEST, "requestId": "r2",
        }))
        .unwrap();
        assert_eq!(bare.agent_id, None);
        let legacy: ProviderUsageListRequest = serde_json::from_value(json!({
            "type": PROVIDER_USAGE_LIST_REQUEST, "requestId": "r3",
        }))
        .unwrap();
        assert_eq!(legacy.request_id, "r3");
    }

    #[test]
    fn full_entry_report_variants_round_trip() {
        let available: UsageReportEntry = serde_json::from_value(json!({
            "id": "claude:main", "account": {"label": "main"},
            "fetchedAt": "2026-10-17T10:06:00Z", "sourceId": "claude",
            "sourceLabel": "Claude", "icon": "claude",
            "defaultEnabled": true,
            "providerInstances": [{"id": "claude", "label": "Claude"}],
            "refresh": "automatic",
            "report": {
                "status": "available",
                "planLabel": "Max 5x",
                "observedAt": "2026-10-17T10:00:00Z",
                "windows": [
                    {"id": "session", "label": "Session", "shortLabel": "5h",
                     "summary": true, "usedPct": 42.5, "remainingPct": 57.5,
                     "resetsAt": "2026-10-17T15:00:00Z", "durationSeconds": 18000,
                     "runsOutAt": null, "shortfallPct": null, "tone": "ok"},
                    {"id": "weekly", "label": "Weekly", "usedPct": 10,
                     "remainingPct": 90, "resetsAt": null, "tone": "default"},
                ],
                "balances": [{"id": "credits", "label": "Credits", "shortLabel": "cr",
                              "used": 2, "remaining": 8, "limit": 10, "unit": "credits",
                              "resetsAt": null, "tone": "warning"}],
                "details": [{"id": "plan", "label": "Plan", "value": "Max",
                             "tone": "default"}],
            },
            "successfulAt": "2026-10-17T10:00:15Z",
            "refreshDeferred": {"reason": "rate limited",
                                "retryAt": "2026-10-17T10:10:00Z"},
            "lastSuccessful": {
                "fetchedAt": "2026-10-17T10:00:00Z",
                "report": {"status": "available", "windows": []},
            },
            "loginErrors": [{
                "harness": "Claude",
                "report": {"status": "error", "error": "Rate limited",
                           "retryAt": "2026-10-17T10:05:00Z"},
            }],
        }))
        .unwrap();
        let UsageEntryReport::Available(data) = &available.report else {
            panic!("available")
        };
        assert_eq!(
            data.windows[0].used_pct,
            Some(Number::from_f64(42.5).unwrap())
        );
        assert_eq!(data.windows[0].tone, Some(ProviderUsageTone::Ok));
        assert_eq!(
            data.balances.as_ref().unwrap()[0].unit,
            ProviderUsageBalanceUnit::Credits
        );
        assert!(matches!(
            available.login_errors.as_ref().unwrap()[0].report,
            UsageLoginErrorReport::Error(_)
        ));
        let wire = serde_json::to_value(&available).unwrap();
        assert_eq!(wire["report"]["status"], "available");
        assert_eq!(wire["report"]["windows"][0]["usedPct"], json!(42.5));
        assert_eq!(wire["lastSuccessful"]["report"]["status"], "available");
        assert_eq!(
            serde_json::from_value::<UsageReportEntry>(wire).unwrap(),
            available
        );

        let unavailable: UsageReportEntry = serde_json::from_value(json!({
            "id": "codex:main", "account": {}, "fetchedAt": "2026-10-05T00:00:00Z",
            "sourceId": "codex", "sourceLabel": "Codex",
            "report": {"status": "unavailable",
                       "problem": {"kind": "expired", "expiresAt": "2026-10-05T00:00:00Z",
                                   "refreshedBy": "pi"}},
        }))
        .unwrap();
        let UsageEntryReport::Unavailable(data) = &unavailable.report else {
            panic!("unavailable")
        };
        assert_eq!(
            data.problem,
            UsageProblem::Expired {
                expires_at: "2026-10-05T00:00:00Z".into(),
                refreshed_by: Some("pi".into()),
            }
        );
        assert_eq!(
            serde_json::to_value(&unavailable).unwrap()["report"]["problem"],
            json!({"kind": "expired", "expiresAt": "2026-10-05T00:00:00Z",
                   "refreshedBy": "pi"})
        );

        for problem in [
            json!({"kind": "rejected", "status": 401, "refreshedBy": "claude"}),
            json!({"kind": "no_quota", "detail": "out"}),
        ] {
            let report: UsageReportEntry = serde_json::from_value(json!({
                "id": "id", "account": {}, "fetchedAt": "t", "sourceId": "s",
                "sourceLabel": "S", "report": {"status": "unavailable", "problem": problem},
            }))
            .unwrap();
            assert_eq!(
                serde_json::to_value(&report).unwrap()["report"]["problem"],
                problem
            );
        }

        let not_fetched: UsageReportEntry = serde_json::from_value(json!({
            "id": "manual", "account": {}, "fetchedAt": "t", "sourceId": "s",
            "sourceLabel": "S", "refresh": "manual",
            "report": {"status": "not_fetched"},
        }))
        .unwrap();
        assert_eq!(
            serde_json::to_value(&not_fetched).unwrap()["report"],
            json!({"status": "not_fetched"})
        );

        // `lastSuccessful.report` and `loginErrors[].report` stay narrowed.
        for bad in [
            json!({
                "id": "id", "account": {}, "fetchedAt": "t", "sourceId": "s",
                "sourceLabel": "S", "report": {"status": "not_fetched"},
                "lastSuccessful": {"fetchedAt": "t",
                                   "report": {"status": "error", "error": "no"}},
            }),
            json!({
                "id": "id", "account": {}, "fetchedAt": "t", "sourceId": "s",
                "sourceLabel": "S", "report": {"status": "not_fetched"},
                "loginErrors": [{"harness": "h",
                                 "report": {"status": "not_fetched"}}],
            }),
        ] {
            assert!(serde_json::from_value::<UsageReportEntry>(bad).is_err());
        }
    }

    #[test]
    fn legacy_response_and_status_event_serialize() {
        let response = ProviderUsageListResponse {
            request_id: "r1".into(),
            fetched_at: "2026-10-05T00:00:00Z".into(),
            providers: vec![ProviderUsage {
                provider_id: "claude".into(),
                display_name: "Claude".into(),
                status: ProviderUsageStatus::Unavailable,
                plan_label: None,
                source_label: Some("claude".into()),
                fetched_at: Some("2026-10-05T00:00:00Z".into()),
                next_refresh_at: None,
                windows: vec![],
                balances: None,
                details: None,
                error: Some("expired".into()),
            }],
        };
        let wire = serde_json::to_value(&response).unwrap();
        assert!(wire["providers"][0]["planLabel"].is_null());
        assert_eq!(wire["providers"][0]["status"], "unavailable");
        assert_eq!(
            serde_json::from_value::<ProviderUsageListResponse>(wire).unwrap(),
            response
        );

        let entry = UsageReportEntry {
            id: "claude:main".into(),
            account: UsageAccount::default(),
            fetched_at: "2026-10-05T00:00:00Z".into(),
            source_id: "claude".into(),
            source_label: "Claude".into(),
            icon: None,
            default_enabled: None,
            provider_instances: None,
            refresh: None,
            report: UsageEntryReport::Error(ErrorReportData {
                error: "boom".into(),
                retry_at: None,
            }),
            successful_at: None,
            refresh_deferred: None,
            last_successful: None,
            login_errors: None,
        };
        let update = UsageListReportsUpdate {
            request_id: "r2".into(),
            report: entry.clone(),
        };
        let wire = serde_json::to_value(&update).unwrap();
        assert_eq!(wire["report"]["report"]["status"], "error");
        assert_eq!(
            serde_json::from_value::<UsageListReportsUpdate>(wire).unwrap(),
            update
        );
        let changed = UsageReportChangedStatus {
            status: UsageReportChangedKind::UsageReportChanged,
            report: entry,
        };
        let wire = serde_json::to_value(&changed).unwrap();
        assert_eq!(wire["status"], "usage_report_changed");
        assert_eq!(
            serde_json::from_value::<UsageReportChangedStatus>(wire).unwrap(),
            changed
        );
        let done = UsageListReportsResponse {
            request_id: "r3".into(),
            error: None,
        };
        let wire = serde_json::to_value(&done).unwrap();
        assert!(wire["error"].is_null());
        assert_eq!(
            serde_json::from_value::<UsageListReportsResponse>(wire).unwrap(),
            done
        );
    }
}
