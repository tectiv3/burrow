//! `AgentMetric` wire payload shared by turn stream events and timeline rows.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AgentMetricTone {
    Default,
    Ok,
    Warning,
    Danger,
}

/// `AgentMetricSchema`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentMetric {
    pub label: String,
    pub value: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tone: Option<AgentMetricTone>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn metric_serializes_tone_only_when_set() {
        let plain = AgentMetric {
            label: "Speed".into(),
            value: "~100 tok/s".into(),
            tone: None,
        };
        assert_eq!(
            serde_json::to_value(&plain).unwrap(),
            json!({"label": "Speed", "value": "~100 tok/s"})
        );
        let ok = AgentMetric {
            label: "Cache".into(),
            value: "75%".into(),
            tone: Some(AgentMetricTone::Ok),
        };
        assert_eq!(
            serde_json::to_value(&ok).unwrap(),
            json!({"label": "Cache", "value": "75%", "tone": "ok"})
        );
        for (tone, wire) in [
            (AgentMetricTone::Default, "default"),
            (AgentMetricTone::Ok, "ok"),
            (AgentMetricTone::Warning, "warning"),
            (AgentMetricTone::Danger, "danger"),
        ] {
            assert_eq!(serde_json::to_value(tone).unwrap(), json!(wire));
        }
    }
}
