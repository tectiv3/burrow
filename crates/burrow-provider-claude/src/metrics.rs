//! Claude turn metrics: request timing from live stream frames and the
//! turn's totals from the result message. Mirrors Paseo's
//! `providers/claude/metrics.ts`.

use burrow_provider::metrics::{
    AgentMetric, MeasuredTokens, cache_metric, cost_metric, format_metric_duration,
    format_metric_rate, tokens_metric,
};

fn amount(value: Option<&serde_json::Value>) -> Option<f64> {
    value
        .and_then(serde_json::Value::as_f64)
        .filter(|number| number.is_finite() && *number >= 0.0)
}

fn duration(label: &str, ms: Option<f64>) -> Vec<AgentMetric> {
    ms.and_then(format_metric_duration)
        .map(|value| vec![AgentMetric::plain(label, value)])
        .unwrap_or_default()
}

fn turn_tokens(result: &serde_json::Value) -> Option<MeasuredTokens> {
    let usage = &result["usage"];
    let input = amount(usage.get("input_tokens"))?;
    let output = amount(usage.get("output_tokens"))?;
    Some(MeasuredTokens {
        input,
        output,
        cache_read: amount(usage.get("cache_read_input_tokens")).unwrap_or(0.0),
        cache_write: amount(usage.get("cache_creation_input_tokens")).unwrap_or(0.0),
    })
}

#[derive(Debug, Default)]
struct OpenRequest {
    started_at: Option<f64>,
    output_tokens: Option<f64>,
}

/// Times one turn's model requests from its stream frames. The result
/// message's `duration_api_ms` is a running total for the query, not a turn.
#[derive(Debug, Default)]
pub struct ClaudeRequestSpeedMeter {
    input_at: Option<f64>,
    last_request_end: Option<f64>,
    open: Option<OpenRequest>,
    tokens: f64,
    duration_ms: f64,
}

impl ClaudeRequestSpeedMeter {
    pub fn reset(&mut self) {
        *self = Self::default();
    }

    /// The turn's prompt or a tool result reached the model.
    pub fn input_arrived(&mut self, at_ms: f64) {
        self.input_at = Some(at_ms);
    }

    pub fn request_started(&mut self, sent_at_ms: Option<f64>) {
        let mut started = f64::NEG_INFINITY;
        for value in [self.input_at, self.last_request_end, sent_at_ms]
            .into_iter()
            .flatten()
        {
            started = started.max(value);
        }
        self.open = Some(OpenRequest {
            started_at: started.is_finite().then_some(started),
            output_tokens: None,
        });
    }

    pub fn request_output_tokens(&mut self, tokens: f64) {
        if let Some(open) = &mut self.open {
            open.output_tokens = Some(tokens);
        }
    }

    pub fn request_stopped(&mut self, at_ms: f64) {
        let Some(request) = self.open.take() else {
            return;
        };
        self.last_request_end = Some(at_ms);
        let (Some(started_at), Some(output_tokens)) = (request.started_at, request.output_tokens)
        else {
            return;
        };
        if output_tokens <= 0.0 || at_ms <= started_at {
            return;
        }
        self.tokens += output_tokens;
        self.duration_ms += at_ms - started_at;
    }

    pub fn model_time_ms(&self) -> Option<f64> {
        (self.duration_ms > 0.0).then_some(self.duration_ms)
    }

    pub fn metrics(&self) -> Vec<AgentMetric> {
        if self.tokens <= 0.0 || self.duration_ms <= 0.0 {
            return Vec::new();
        }
        format_metric_rate(self.tokens / (self.duration_ms / 1000.0))
            .map(|value| vec![AgentMetric::plain("Speed", value)])
            .unwrap_or_default()
    }
}

/// Reads results in the order one query reports them. Cost is a running
/// total for the query, so a turn's cost is the change since the last result.
#[derive(Debug, Default)]
pub struct ClaudeResultMeter {
    total_cost_usd: Option<f64>,
}

impl ClaudeResultMeter {
    /// A new query may start its running total from a saved one.
    pub fn query_started(&mut self) {
        self.total_cost_usd = None;
    }

    pub fn observe(
        &mut self,
        result: &serde_json::Value,
        model: Option<&str>,
        requests: Option<&ClaudeRequestSpeedMeter>,
    ) -> Vec<AgentMetric> {
        let total = amount(result.get("total_cost_usd"));
        let previous = self.total_cost_usd;
        // A crashed run reports zero; keep counting from the last real total.
        if let Some(total) = total.filter(|total| *total > 0.0) {
            self.total_cost_usd = Some(total);
        }
        let turn_cost = match (total, previous) {
            (Some(total), Some(previous)) if total >= previous => Some(total - previous),
            _ => None,
        };
        let tokens = turn_tokens(result);
        let steps = amount(result.get("num_turns"));
        let mut metrics = Vec::new();
        if let Some(model) = model.filter(|model| !model.trim().is_empty()) {
            metrics.push(AgentMetric::plain("Model", model));
        }
        if let Some(requests) = requests {
            metrics.extend(requests.metrics());
        }
        metrics.extend(duration("Elapsed", amount(result.get("duration_ms"))));
        metrics.extend(duration(
            "Model time",
            requests.and_then(ClaudeRequestSpeedMeter::model_time_ms),
        ));
        metrics.extend(duration("TTFT", amount(result.get("ttft_ms"))));
        if let Some(steps) = steps.filter(|steps| *steps > 1.0) {
            metrics.push(AgentMetric::plain("Steps", format!("{}", steps as i64)));
        }
        if let Some(tokens) = &tokens {
            metrics.extend(tokens_metric(tokens.input, tokens.output));
            metrics.extend(cache_metric(tokens, "Cache"));
        }
        metrics.extend(cost_metric(turn_cost));
        metrics
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn request_speed_vectors() {
        let mut meter = ClaudeRequestSpeedMeter::default();
        meter.input_arrived(1000.0);
        meter.request_started(None);
        meter.request_output_tokens(300.0);
        meter.request_stopped(3000.0);
        assert_eq!(
            serde_json::to_value(meter.metrics()).unwrap(),
            json!([{"label": "Speed", "value": "~150 tok/s"}])
        );

        let mut meter = ClaudeRequestSpeedMeter::default();
        meter.input_arrived(0.0);
        meter.request_started(None);
        meter.request_output_tokens(100.0);
        meter.request_stopped(2000.0);
        meter.input_arrived(12000.0);
        meter.request_started(None);
        meter.request_output_tokens(300.0);
        meter.request_stopped(14000.0);
        assert_eq!(
            serde_json::to_value(meter.metrics()).unwrap(),
            json!([{"label": "Speed", "value": "~100 tok/s"}])
        );

        let mut meter = ClaudeRequestSpeedMeter::default();
        meter.input_arrived(0.0);
        meter.request_started(None);
        meter.request_output_tokens(100.0);
        meter.request_stopped(2000.0);
        meter.request_started(None);
        meter.request_output_tokens(100.0);
        meter.request_stopped(3000.0);
        assert_eq!(
            serde_json::to_value(meter.metrics()).unwrap(),
            json!([{"label": "Speed", "value": "~67 tok/s"}])
        );

        let mut meter = ClaudeRequestSpeedMeter::default();
        meter.input_arrived(0.0);
        meter.request_started(Some(1000.0));
        meter.request_output_tokens(100.0);
        meter.request_stopped(3000.0);
        assert_eq!(
            serde_json::to_value(meter.metrics()).unwrap(),
            json!([{"label": "Speed", "value": "~50 tok/s"}])
        );
        assert_eq!(meter.model_time_ms(), Some(2000.0));

        let mut meter = ClaudeRequestSpeedMeter::default();
        meter.input_arrived(0.0);
        meter.request_started(None);
        meter.request_output_tokens(50.0);
        meter.request_output_tokens(200.0);
        meter.request_stopped(1000.0);
        assert_eq!(
            serde_json::to_value(meter.metrics()).unwrap(),
            json!([{"label": "Speed", "value": "~200 tok/s"}])
        );

        let mut meter = ClaudeRequestSpeedMeter::default();
        meter.input_arrived(0.0);
        meter.request_started(None);
        meter.request_output_tokens(9999.0);
        meter.request_started(None);
        meter.request_output_tokens(100.0);
        meter.request_stopped(2000.0);
        assert_eq!(
            serde_json::to_value(meter.metrics()).unwrap(),
            json!([{"label": "Speed", "value": "~50 tok/s"}])
        );

        let mut meter = ClaudeRequestSpeedMeter::default();
        meter.request_started(None);
        meter.request_output_tokens(500.0);
        meter.request_stopped(1000.0);
        assert!(meter.metrics().is_empty());
        meter.input_arrived(2000.0);
        meter.request_started(None);
        meter.request_stopped(3000.0);
        meter.input_arrived(4000.0);
        meter.request_started(None);
        meter.request_output_tokens(0.0);
        meter.request_stopped(5000.0);
        meter.input_arrived(6000.0);
        meter.request_started(None);
        meter.request_output_tokens(100.0);
        meter.request_stopped(6000.0);
        assert!(meter.metrics().is_empty());
        meter.input_arrived(7000.0);
        meter.request_started(None);
        meter.request_output_tokens(100.0);
        meter.request_stopped(8000.0);
        assert_eq!(
            serde_json::to_value(meter.metrics()).unwrap(),
            json!([{"label": "Speed", "value": "~100 tok/s"}])
        );

        let mut meter = ClaudeRequestSpeedMeter::default();
        meter.input_arrived(0.0);
        meter.request_started(None);
        meter.request_output_tokens(100000.0);
        meter.request_stopped(1000.0);
        assert!(meter.metrics().is_empty());

        let mut meter = ClaudeRequestSpeedMeter::default();
        meter.input_arrived(0.0);
        meter.request_started(None);
        meter.request_output_tokens(100.0);
        meter.request_stopped(1000.0);
        meter.reset();
        assert!(meter.metrics().is_empty());
        meter.request_started(None);
        meter.request_output_tokens(100.0);
        meter.request_stopped(2000.0);
        assert!(meter.metrics().is_empty());
    }

    #[test]
    fn result_metrics_follow_the_fork_order() {
        let mut requests = ClaudeRequestSpeedMeter::default();
        requests.input_arrived(0.0);
        requests.request_started(None);
        requests.request_output_tokens(100.0);
        requests.request_stopped(2000.0);
        let mut meter = ClaudeResultMeter::default();
        meter.query_started();
        let result = json!({
            "duration_ms": 9000.0,
            "duration_api_ms": 60000.0,
            "ttft_ms": 800.0,
            "num_turns": 3,
            "total_cost_usd": 0.0,
            "usage": {
                "input_tokens": 1000,
                "output_tokens": 600,
                "cache_read_input_tokens": 3000,
                "cache_creation_input_tokens": 0
            }
        });
        let metrics = meter.observe(&result, Some("claude-sonnet-4-6"), Some(&requests));
        assert_eq!(
            serde_json::to_value(metrics).unwrap(),
            json!([
                {"label": "Model", "value": "claude-sonnet-4-6"},
                {"label": "Speed", "value": "~50 tok/s"},
                {"label": "Elapsed", "value": "9.0s"},
                {"label": "Model time", "value": "2.0s"},
                {"label": "TTFT", "value": "0.8s"},
                {"label": "Steps", "value": "3"},
                {"label": "Tokens", "value": "1.0K ↑ · 600 ↓"},
                {"label": "Cache", "value": "75%", "tone": "ok"}
            ])
        );
        let metrics = meter.observe(&result, None, Some(&requests));
        assert_eq!(metrics[0].label, "Speed");
    }

    #[test]
    fn turn_cost_is_the_delta_from_the_running_total() {
        let mut meter = ClaudeResultMeter::default();
        meter.query_started();
        let result = |cost: f64| {
            json!({
                "duration_ms": 1000.0,
                "total_cost_usd": cost,
                "usage": {"input_tokens": 10, "output_tokens": 5}
            })
        };
        assert!(
            !meter
                .observe(&result(0.5), None, None)
                .iter()
                .any(|m| m.label == "Cost")
        );
        let second = meter.observe(&result(0.75), None, None);
        assert!(
            second
                .iter()
                .any(|m| m.label == "Cost" && m.value == "$0.250")
        );
        meter.query_started();
        assert!(
            !meter
                .observe(&result(0.9), None, None)
                .iter()
                .any(|m| m.label == "Cost")
        );
    }
}
