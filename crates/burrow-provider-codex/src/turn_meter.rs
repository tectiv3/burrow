//! Codex turn metering from `thread/tokenUsage/updated` and root-thread item
//! timing. Mirrors Paseo's `providers/codex/turn-meter.ts`.

use std::collections::HashMap;

use burrow_provider::metrics::{
    AgentMetric, MeasuredStep, MeasuredTokens, TurnMeter, measured_turn_metrics,
};
use serde_json::Value;

const LOCAL_TOOL_ITEM_TYPES: &[&str] = &[
    "commandExecution",
    "fileChange",
    "mcpToolCall",
    "dynamicToolCall",
    "collabAgentToolCall",
    "imageView",
    "sleep",
];

pub fn is_local_tool_item_type(kind: Option<&str>) -> bool {
    kind.is_some_and(|kind| LOCAL_TOOL_ITEM_TYPES.contains(&kind))
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct TokenBreakdown {
    input: f64,
    cached_input: f64,
    output: f64,
    total: f64,
}

fn read_breakdown(value: &Value) -> Option<TokenBreakdown> {
    let object = value.as_object()?;
    let read = |key: &str| {
        object
            .get(key)
            .and_then(Value::as_f64)
            .filter(|n| n.is_finite() && *n >= 0.0)
    };
    let input = read("inputTokens")?;
    let cached_input = read("cachedInputTokens")?;
    let output = read("outputTokens")?;
    Some(TokenBreakdown {
        input,
        cached_input,
        output,
        total: read("totalTokens").unwrap_or(input + output),
    })
}

fn breakdown_key(breakdown: &TokenBreakdown) -> String {
    format!(
        "{}:{}:{}:{}",
        breakdown.input, breakdown.cached_input, breakdown.output, breakdown.total
    )
}

#[derive(Debug, Clone, Copy)]
struct ToolRun {
    started_at: f64,
    ended_at: Option<f64>,
}

/// Meters a Codex turn: each `thread/tokenUsage/updated` ends one model
/// request, and the next begins when the tools that response called finish.
#[derive(Debug, Default)]
pub struct CodexTurnMeter {
    meter: TurnMeter,
    active: bool,
    request_started_at: f64,
    prompt_accepted: bool,
    pending_tools: HashMap<String, ToolRun>,
    reported_tools: HashMap<String, ToolRun>,
    /// Kept across turns: totals are cumulative for the thread, so a replay
    /// of unchanged totals is a repeat.
    last_total_key: Option<String>,
}

impl CodexTurnMeter {
    pub fn begin(&mut self, now: f64) {
        self.meter.begin(now);
        self.active = true;
        self.request_started_at = now;
        self.prompt_accepted = false;
        self.pending_tools.clear();
        self.reported_tools.clear();
    }

    /// Codex can spend seconds starting up before accepting the prompt; only
    /// the first prompt counts, since a later steer can land mid-request.
    pub fn user_message(&mut self, now: f64) {
        if !self.active || self.prompt_accepted {
            return;
        }
        self.prompt_accepted = true;
        self.request_started_at = now;
    }

    pub fn reset(&mut self) {
        self.meter.reset();
        self.active = false;
        self.pending_tools.clear();
        self.reported_tools.clear();
    }

    pub fn tool_started(&mut self, id: &str, now: f64) {
        if !self.active {
            return;
        }
        self.meter.tool_started(id, now);
        self.pending_tools.insert(
            id.to_string(),
            ToolRun {
                started_at: now,
                ended_at: None,
            },
        );
    }

    pub fn tool_ended(&mut self, id: &str, now: f64) {
        if !self.active {
            return;
        }
        self.meter.tool_ended(id, now);
        if let Some(reported) = self.reported_tools.get_mut(id) {
            reported.ended_at = Some(now);
            self.request_started_at = self.request_started_at.max(now);
            return;
        }
        if let Some(pending) = self.pending_tools.get_mut(id) {
            pending.ended_at = Some(now);
        }
    }

    /// One `thread/tokenUsage/updated` payload. `inputTokens` includes
    /// `cachedInputTokens`, so uncached input is their difference.
    pub fn token_usage(&mut self, token_usage: &Value, model: Option<&str>, now: f64) {
        let total = read_breakdown(&token_usage["total"]);
        let total_key = total.as_ref().map(breakdown_key);
        if let Some(key) = &total_key
            && self.last_total_key.as_deref() == Some(key.as_str())
        {
            return;
        }
        if let Some(key) = total_key {
            self.last_total_key = Some(key);
        }
        if !self.active {
            return;
        }
        let Some(last) = read_breakdown(&token_usage["last"]) else {
            return;
        };
        let tools: Vec<ToolRun> = self.pending_tools.values().copied().collect();
        let generation_ended_at = if tools.is_empty() {
            now
        } else {
            now.min(
                tools
                    .iter()
                    .map(|tool| tool.started_at)
                    .fold(f64::NEG_INFINITY, f64::max),
            )
        };
        let tokens = MeasuredTokens {
            input: (last.input - last.cached_input).max(0.0),
            output: last.output,
            cache_read: last.cached_input,
            cache_write: 0.0,
        };
        self.meter.step(
            MeasuredStep {
                model: model.map(str::to_string),
                tokens: Some(tokens),
                cost_usd: None,
                duration_ms: Some((generation_ended_at - self.request_started_at).max(0.0)),
                ttft_ms: None,
                ended_at: Some(now),
            },
            now,
        );
        // Tools still running push the next request later when they end.
        let ended_at = tools
            .iter()
            .filter_map(|tool| tool.ended_at)
            .fold(f64::NEG_INFINITY, f64::max);
        self.request_started_at = if tools.is_empty() {
            now
        } else {
            generation_ended_at.max(ended_at)
        };
        self.reported_tools = std::mem::take(&mut self.pending_tools);
    }

    pub fn finish(&mut self, now: f64) -> Vec<AgentMetric> {
        if !self.active {
            return Vec::new();
        }
        let metrics = measured_turn_metrics(&self.meter.finish(now));
        self.reset();
        metrics
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn usage(
        input: f64,
        cached: f64,
        output: f64,
        total_input: f64,
        total_cached: f64,
        total_output: f64,
    ) -> Value {
        let breakdown = |input: f64, cached: f64, output: f64| {
            json!({
                "inputTokens": input,
                "cachedInputTokens": cached,
                "outputTokens": output,
                "reasoningOutputTokens": 0,
                "totalTokens": input + output,
            })
        };
        json!({
            "last": breakdown(input, cached, output),
            "total": breakdown(total_input, total_cached, total_output),
            "modelContextWindow": 200000,
        })
    }

    fn labels(metrics: &[AgentMetric]) -> Vec<(String, String)> {
        metrics
            .iter()
            .map(|m| (m.label.clone(), m.value.clone()))
            .collect()
    }

    #[test]
    fn times_a_turn_from_its_first_prompt_not_startup_or_a_steer() {
        let mut meter = CodexTurnMeter::default();
        meter.begin(10_000.0);
        meter.user_message(14_000.0);
        meter.user_message(15_000.0);
        meter.token_usage(
            &usage(100.0, 0.0, 200.0, 100.0, 0.0, 200.0),
            Some("codex"),
            16_000.0,
        );
        let metrics = meter.finish(16_000.0);
        assert_eq!(
            labels(&metrics),
            vec![
                ("Model".into(), "codex".into()),
                ("Speed".into(), "~100 tok/s".into()),
                ("Elapsed".into(), "6.0s".into()),
                ("Model time".into(), "2.0s".into()),
                ("Tokens".into(), "100 ↑ · 200 ↓".into()),
                ("Cache".into(), "0%".into()),
            ]
        );
    }

    #[test]
    fn keeps_tool_time_out_of_model_time_before_and_after_usage() {
        let mut meter = CodexTurnMeter::default();
        meter.begin(10_000.0);
        meter.tool_started("cmd-1", 12_000.0);
        meter.tool_ended("cmd-1", 15_000.0);
        meter.token_usage(
            &usage(1000.0, 400.0, 100.0, 1000.0, 400.0, 100.0),
            Some("gpt-5.4"),
            15_020.0,
        );
        meter.token_usage(
            &usage(1500.0, 500.0, 300.0, 2500.0, 900.0, 400.0),
            Some("gpt-5.4"),
            17_000.0,
        );
        let metrics = meter.finish(17_500.0);
        assert_eq!(
            serde_json::to_value(&metrics).unwrap(),
            json!([
                {"label": "Model", "value": "gpt-5.4"},
                {"label": "Speed", "value": "~100 tok/s"},
                {"label": "Elapsed", "value": "7.5s"},
                {"label": "Model time", "value": "4.0s"},
                {"label": "Tool time", "value": "3.0s"},
                {"label": "Steps", "value": "2"},
                {"label": "Tokens", "value": "1.6K ↑ · 400 ↓"},
                {"label": "Cache", "value": "36%"}
            ])
        );

        let mut meter = CodexTurnMeter::default();
        meter.begin(10_000.0);
        meter.tool_started("cmd-1", 11_900.0);
        meter.token_usage(
            &usage(1000.0, 400.0, 100.0, 1000.0, 400.0, 100.0),
            Some("gpt-5.4"),
            12_000.0,
        );
        meter.tool_ended("cmd-1", 15_000.0);
        meter.token_usage(
            &usage(1500.0, 500.0, 300.0, 2500.0, 900.0, 400.0),
            Some("gpt-5.4"),
            17_000.0,
        );
        let metrics = meter.finish(17_500.0);
        assert_eq!(
            labels(&metrics),
            vec![
                ("Model".into(), "gpt-5.4".into()),
                ("Speed".into(), "~103 tok/s".into()),
                ("Elapsed".into(), "7.5s".into()),
                ("Model time".into(), "3.9s".into()),
                ("Tool time".into(), "3.1s".into()),
                ("Steps".into(), "2".into()),
                ("Tokens".into(), "1.6K ↑ · 400 ↓".into()),
                ("Cache".into(), "36%".into()),
            ]
        );
    }

    #[test]
    fn counts_a_repeated_usage_notification_once_and_omits_metrics_without_a_request() {
        let mut meter = CodexTurnMeter::default();
        let notification = usage(100.0, 0.0, 200.0, 100.0, 0.0, 200.0);
        meter.begin(0.0);
        meter.token_usage(&notification, None, 2000.0);
        meter.token_usage(&notification, None, 2050.0);
        let metrics = meter.finish(2100.0);
        assert!(
            metrics
                .iter()
                .any(|m| m.label == "Speed" && m.value == "~100 tok/s")
        );
        assert!(metrics.iter().all(|m| m.label != "Steps"));

        let mut meter = CodexTurnMeter::default();
        meter.token_usage(&usage(100.0, 0.0, 200.0, 100.0, 0.0, 200.0), None, 0.0);
        meter.begin(1000.0);
        assert!(meter.finish(2000.0).is_empty());
    }

    #[test]
    fn starts_each_turn_clean_and_keeps_dedupe_state() {
        let mut meter = CodexTurnMeter::default();
        meter.begin(0.0);
        meter.token_usage(&usage(100.0, 0.0, 200.0, 100.0, 0.0, 200.0), None, 1000.0);
        meter.finish(1500.0);
        meter.begin(3000.0);
        meter.token_usage(&usage(120.0, 0.0, 400.0, 220.0, 0.0, 600.0), None, 5000.0);
        let metrics = meter.finish(5000.0);
        assert!(
            metrics
                .iter()
                .any(|m| m.label == "Elapsed" && m.value == "2.0s")
        );
        assert!(
            metrics
                .iter()
                .any(|m| m.label == "Speed" && m.value == "~200 tok/s")
        );
    }
}
