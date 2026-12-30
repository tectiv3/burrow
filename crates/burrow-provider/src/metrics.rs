//! Turn metric formatting and aggregation shared by providers that report
//! per-request timing. The formulas mirror Paseo's `providers/metrics.ts`
//! and `providers/turn-metrics.ts`.

use serde::{Deserialize, Serialize};

pub const MAX_METRICS: usize = 32;
pub const MAX_METRIC_TEXT: usize = 256;
const MAX_PLAUSIBLE_TOKENS_PER_SECOND: f64 = 5000.0;
const MIN_SPEED_DURATION_MS: f64 = 100.0;
const CACHE_HIT_OK_PERCENT: i64 = 50;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MetricTone {
    Default,
    Ok,
    Warning,
    Danger,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentMetric {
    pub label: String,
    pub value: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tone: Option<MetricTone>,
}

impl AgentMetric {
    pub fn plain(label: impl Into<String>, value: impl Into<String>) -> Self {
        Self {
            label: label.into(),
            value: value.into(),
            tone: None,
        }
    }
}

fn round(value: f64) -> f64 {
    (value + 0.5).floor()
}

pub fn format_metric_duration(ms: f64) -> Option<String> {
    if !ms.is_finite() || ms < 0.0 {
        return None;
    }
    if ms > 0.0 && ms < 50.0 {
        return Some("<0.1s".into());
    }
    let tenths = round(ms / 100.0) as i64;
    if tenths < 600 {
        return Some(format!("{:.1}s", tenths as f64 / 10.0));
    }
    let seconds = round(ms / 1000.0) as i64;
    Some(format!("{}m {}s", seconds / 60, seconds % 60))
}

pub fn format_metric_tokens(tokens: f64) -> String {
    if !tokens.is_finite() || tokens <= 0.0 {
        return "0".into();
    }
    let count = round(tokens);
    if count < 1000.0 {
        return format!("{}", count as i64);
    }
    let tenths_of_ten_thousand = round(count / 100.0);
    if tenths_of_ten_thousand < 10_000.0 {
        return format!("{:.1}K", tenths_of_ten_thousand / 10.0);
    }
    format!("{:.1}M", round(count / 100_000.0) / 10.0)
}

pub fn format_token_pair(input: f64, output: f64) -> String {
    format!(
        "{} ↑ · {} ↓",
        format_metric_tokens(input),
        format_metric_tokens(output)
    )
}

/// Rates above the plausibility cap come from a bad timestamp, not a fast model.
pub fn format_metric_rate(tokens_per_second: f64) -> Option<String> {
    if !tokens_per_second.is_finite() || tokens_per_second > MAX_PLAUSIBLE_TOKENS_PER_SECOND {
        return None;
    }
    let rounded = round(tokens_per_second) as i64;
    (rounded > 0).then(|| format!("~{rounded} tok/s"))
}

pub fn format_metric_cost(usd: f64) -> Option<String> {
    if !usd.is_finite() || usd <= 0.0 {
        return None;
    }
    if usd < 0.0005 {
        return Some("<$0.001".into());
    }
    // 0.9995 is where three decimals would round up to "$1.000".
    Some(if usd < 0.9995 {
        format!("${usd:.3}")
    } else {
        format!("${usd:.2}")
    })
}

pub fn compute_cache_hit_percent(input: f64, cache_read: f64, cache_write: f64) -> Option<i64> {
    let counts = [input, cache_read, cache_write];
    if counts.iter().any(|c| !c.is_finite() || *c < 0.0) {
        return None;
    }
    let prompt = input + cache_read + cache_write;
    (prompt > 0.0).then(|| round((cache_read / prompt) * 100.0) as i64)
}

pub fn cache_hit_tone(percent: i64) -> Option<MetricTone> {
    (percent >= CACHE_HIT_OK_PERCENT).then_some(MetricTone::Ok)
}

/// Unions overlapping or touching intervals, so parallel tool calls count once.
pub fn merge_time_intervals(intervals: &[(f64, f64)]) -> Vec<(f64, f64)> {
    let mut ordered: Vec<(f64, f64)> = intervals
        .iter()
        .copied()
        .filter(|(start, end)| start.is_finite() && end.is_finite() && end >= start)
        .collect();
    ordered.sort_by(|a, b| a.0.total_cmp(&b.0));
    let mut merged: Vec<(f64, f64)> = Vec::new();
    for (start, end) in ordered {
        match merged.last_mut() {
            Some(current) if start <= current.1 => current.1 = current.1.max(end),
            _ => merged.push((start, end)),
        }
    }
    merged
}

fn truncate_chars(value: &str, max: usize) -> String {
    value.chars().take(max).collect()
}

pub fn sanitize_metrics(metrics: impl IntoIterator<Item = AgentMetric>) -> Vec<AgentMetric> {
    let mut sanitized = Vec::new();
    for metric in metrics {
        if metric.label.is_empty() {
            continue;
        }
        sanitized.push(AgentMetric {
            label: truncate_chars(&metric.label, MAX_METRIC_TEXT),
            value: truncate_chars(&metric.value, MAX_METRIC_TEXT),
            tone: metric.tone,
        });
        if sanitized.len() == MAX_METRICS {
            break;
        }
    }
    sanitized
}

pub fn with_model_metric(mut metrics: Vec<AgentMetric>, model: Option<&str>) -> Vec<AgentMetric> {
    let model = model.map(str::trim).filter(|m| !m.is_empty());
    if let Some(model) = model
        && !metrics
            .iter()
            .any(|metric| metric.label.eq_ignore_ascii_case("model"))
    {
        metrics.insert(0, AgentMetric::plain("Model", model));
    }
    metrics
}

#[derive(Debug, Clone, PartialEq)]
pub struct MeasuredTokens {
    /// Uncached prompt tokens.
    pub input: f64,
    /// Generated tokens, reasoning included.
    pub output: f64,
    pub cache_read: f64,
    pub cache_write: f64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct MeasuredStep {
    pub model: Option<String>,
    pub tokens: Option<MeasuredTokens>,
    pub cost_usd: Option<f64>,
    pub duration_ms: Option<f64>,
    pub ttft_ms: Option<f64>,
    pub ended_at: Option<f64>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct MeasuredTurn {
    pub steps: Vec<MeasuredStep>,
    pub started_at: Option<f64>,
    pub ended_at: Option<f64>,
    pub tool_ms: Option<f64>,
}

fn sum_all(values: impl IntoIterator<Item = Option<f64>>) -> Option<f64> {
    let mut total = 0.0;
    for value in values {
        let value = value.filter(|v| v.is_finite() && *v >= 0.0)?;
        total += value;
    }
    Some(total)
}

fn sum_tokens(steps: &[MeasuredStep]) -> Option<MeasuredTokens> {
    let pick = |read: fn(&MeasuredTokens) -> f64| {
        sum_all(steps.iter().map(|step| step.tokens.as_ref().map(read)))
    };
    let input = pick(|tokens| tokens.input)?;
    let output = pick(|tokens| tokens.output)?;
    let cache_read = pick(|tokens| tokens.cache_read)?;
    let cache_write = pick(|tokens| tokens.cache_write)?;
    Some(MeasuredTokens {
        input,
        output,
        cache_read,
        cache_write,
    })
}

fn total_duration(runs: &[(f64, f64)]) -> f64 {
    merge_time_intervals(runs)
        .into_iter()
        .map(|(start, end)| end - start)
        .sum()
}

fn metric(label: &str, value: Option<String>) -> Vec<AgentMetric> {
    value
        .map(|value| vec![AgentMetric::plain(label, value)])
        .unwrap_or_default()
}

fn duration(label: &str, ms: Option<f64>) -> Vec<AgentMetric> {
    metric(label, ms.and_then(format_metric_duration))
}

fn speed(tokens: Option<&MeasuredTokens>, model_ms: Option<f64>) -> Option<String> {
    let tokens = tokens?;
    let model_ms = model_ms.filter(|ms| *ms >= MIN_SPEED_DURATION_MS)?;
    format_metric_rate(tokens.output / (model_ms / 1000.0))
}

pub fn tokens_metric(input: f64, output: f64) -> Vec<AgentMetric> {
    if input + output <= 0.0 {
        return Vec::new();
    }
    vec![AgentMetric::plain(
        "Tokens",
        format_token_pair(input, output),
    )]
}

pub fn cache_metric(tokens: &MeasuredTokens, label: &str) -> Vec<AgentMetric> {
    let Some(percent) =
        compute_cache_hit_percent(tokens.input, tokens.cache_read, tokens.cache_write)
    else {
        return Vec::new();
    };
    vec![AgentMetric {
        label: label.into(),
        value: format!("{percent}%"),
        tone: cache_hit_tone(percent),
    }]
}

pub fn cost_metric(usd: Option<f64>) -> Vec<AgentMetric> {
    metric("Cost", usd.and_then(format_metric_cost))
}

/// Ordered metrics of a turn: the same order Paseo's `measuredTurnMetrics` builds.
pub fn measured_turn_metrics(turn: &MeasuredTurn) -> Vec<AgentMetric> {
    let steps = &turn.steps;
    let Some(last) = steps.last() else {
        return Vec::new();
    };
    let tokens = sum_tokens(steps);
    let model_ms = sum_all(steps.iter().map(|step| step.duration_ms));
    let ttft_total = sum_all(steps.iter().map(|step| step.ttft_ms));
    let elapsed_ms = match (turn.started_at, turn.ended_at) {
        (Some(start), Some(end)) if end.is_finite() && start.is_finite() && end >= start => {
            Some(end - start)
        }
        _ => None,
    };
    let mut metrics = Vec::new();
    metrics.extend(metric("Model", last.model.clone()));
    metrics.extend(metric("Speed", speed(tokens.as_ref(), model_ms)));
    metrics.extend(duration("Elapsed", elapsed_ms));
    metrics.extend(duration("Model time", model_ms));
    if let Some(tool_ms) = turn.tool_ms.filter(|ms| *ms > 0.0) {
        metrics.extend(duration("Tool time", Some(tool_ms)));
    }
    metrics.extend(duration(
        if steps.len() == 1 {
            "TTFT"
        } else {
            "Average TTFT"
        },
        ttft_total.map(|total| total / steps.len() as f64),
    ));
    if steps.len() > 1 {
        metrics.push(AgentMetric::plain("Steps", steps.len().to_string()));
    }
    if let Some(tokens) = &tokens {
        metrics.extend(tokens_metric(tokens.input, tokens.output));
        metrics.extend(cache_metric(tokens, "Cache"));
    }
    metrics.extend(cost_metric(sum_all(steps.iter().map(|step| step.cost_usd))));
    metrics
}

/// Measures one live turn: its replies and when its local tools ran.
#[derive(Debug, Default)]
pub struct TurnMeter {
    started_at: Option<f64>,
    steps: Vec<MeasuredStep>,
    running: std::collections::HashMap<String, f64>,
    tool_runs: Vec<(f64, f64)>,
}

impl TurnMeter {
    pub fn begin(&mut self, now: f64) {
        self.reset();
        self.started_at = Some(now);
    }

    pub fn reset(&mut self) {
        self.started_at = None;
        self.steps.clear();
        self.running.clear();
        self.tool_runs.clear();
    }

    pub fn step(&mut self, step: MeasuredStep, now: f64) {
        self.started_at.get_or_insert(now);
        self.steps.push(step);
    }

    pub fn tool_started(&mut self, id: &str, now: f64) {
        self.started_at.get_or_insert(now);
        self.running.insert(id.to_string(), now);
    }

    pub fn tool_ended(&mut self, id: &str, now: f64) {
        if let Some(started) = self.running.remove(id) {
            self.tool_runs.push((started, now));
        }
    }

    pub fn finish(&self, now: f64) -> MeasuredTurn {
        let tool_ms = (!self.tool_runs.is_empty()).then(|| total_duration(&self.tool_runs));
        MeasuredTurn {
            steps: self.steps.clone(),
            started_at: self.started_at,
            ended_at: Some(now),
            tool_ms,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn formatters_match_the_fork_vectors() {
        for (ms, expected) in [
            (1.0, "<0.1s"),
            (49.0, "<0.1s"),
            (50.0, "0.1s"),
            (0.0, "0.0s"),
            (1240.0, "1.2s"),
            (12350.0, "12.4s"),
            (59940.0, "59.9s"),
            (59960.0, "1m 0s"),
            (60000.0, "1m 0s"),
            (125400.0, "2m 5s"),
            (3725000.0, "62m 5s"),
        ] {
            assert_eq!(
                format_metric_duration(ms).as_deref(),
                Some(expected),
                "{ms}"
            );
        }
        for ms in [-1.0, f64::NAN, f64::INFINITY] {
            assert_eq!(format_metric_duration(ms), None, "{ms}");
        }
        for (tokens, expected) in [
            (0.0, "0"),
            (7.0, "7"),
            (999.0, "999"),
            (999.6, "1.0K"),
            (1000.0, "1.0K"),
            (1234.0, "1.2K"),
            (18900.0, "18.9K"),
            (999949.0, "999.9K"),
            (999950.0, "1.0M"),
            (1234567.0, "1.2M"),
            (2500000000.0, "2500.0M"),
        ] {
            assert_eq!(format_metric_tokens(tokens), expected, "{tokens}");
        }
        assert_eq!(format_token_pair(18900.0, 2300.0), "18.9K ↑ · 2.3K ↓");
        for (rate, expected) in [
            (163.4, Some("~163 tok/s")),
            (1.0, Some("~1 tok/s")),
            (5000.0, Some("~5000 tok/s")),
            (0.0, None),
            (-3.0, None),
            (0.2, None),
            (5000.1, None),
            (f64::NAN, None),
        ] {
            assert_eq!(format_metric_rate(rate).as_deref(), expected, "{rate}");
        }
        for (usd, expected) in [
            (0.042, Some("$0.042")),
            (0.0421, Some("$0.042")),
            (0.5, Some("$0.500")),
            (0.0004, Some("<$0.001")),
            (0.9996, Some("$1.00")),
            (1.234, Some("$1.23")),
            (1234.5, Some("$1234.50")),
            (0.0, None),
            (-1.0, None),
        ] {
            assert_eq!(format_metric_cost(usd).as_deref(), expected, "{usd}");
        }
        assert_eq!(compute_cache_hit_percent(100.0, 820.0, 80.0), Some(82));
        assert_eq!(compute_cache_hit_percent(2.0, 1.0, 0.0), Some(33));
        assert_eq!(compute_cache_hit_percent(100.0, 0.0, 0.0), Some(0));
        assert_eq!(compute_cache_hit_percent(0.0, 500.0, 0.0), Some(100));
        assert_eq!(compute_cache_hit_percent(0.0, 0.0, 0.0), None);
        assert_eq!(compute_cache_hit_percent(10.0, -4.0, 0.0), None);
        assert_eq!(cache_hit_tone(50), Some(MetricTone::Ok));
        assert_eq!(cache_hit_tone(49), None);
        assert_eq!(
            merge_time_intervals(&[
                (50.0, 80.0),
                (0.0, 10.0),
                (5.0, 20.0),
                (20.0, 30.0),
                (60.0, 70.0)
            ]),
            vec![(0.0, 30.0), (50.0, 80.0)]
        );
        assert_eq!(
            merge_time_intervals(&[(10.0, 5.0), (1.0, 2.0)]),
            vec![(1.0, 2.0)]
        );
    }

    #[test]
    fn measured_turn_metrics_match_the_fork_vectors() {
        let step = MeasuredStep {
            model: Some("claude-sonnet".into()),
            tokens: Some(MeasuredTokens {
                input: 1000.0,
                output: 500.0,
                cache_read: 3000.0,
                cache_write: 0.0,
            }),
            cost_usd: Some(0.01),
            duration_ms: Some(2000.0),
            ttft_ms: Some(400.0),
            ended_at: None,
        };
        let metrics = measured_turn_metrics(&MeasuredTurn {
            steps: vec![step.clone()],
            started_at: Some(1000.0),
            ended_at: Some(3500.0),
            tool_ms: None,
        });
        assert_eq!(
            serde_json::to_value(&metrics).unwrap(),
            json!([
                {"label": "Model", "value": "claude-sonnet"},
                {"label": "Speed", "value": "~250 tok/s"},
                {"label": "Elapsed", "value": "2.5s"},
                {"label": "Model time", "value": "2.0s"},
                {"label": "TTFT", "value": "0.4s"},
                {"label": "Tokens", "value": "1.0K ↑ · 500 ↓"},
                {"label": "Cache", "value": "75%", "tone": "ok"},
                {"label": "Cost", "value": "$0.010"}
            ])
        );
        let second = MeasuredStep {
            model: Some("second".into()),
            duration_ms: Some(3000.0),
            ttft_ms: Some(600.0),
            cost_usd: Some(0.02),
            ..step.clone()
        };
        let first = MeasuredStep {
            model: Some("first".into()),
            ttft_ms: Some(200.0),
            ..step.clone()
        };
        let metrics = measured_turn_metrics(&MeasuredTurn {
            steps: vec![first, second],
            started_at: Some(0.0),
            ended_at: Some(9000.0),
            tool_ms: Some(3500.0),
        });
        assert_eq!(
            serde_json::to_value(&metrics).unwrap(),
            json!([
                {"label": "Model", "value": "second"},
                {"label": "Speed", "value": "~200 tok/s"},
                {"label": "Elapsed", "value": "9.0s"},
                {"label": "Model time", "value": "5.0s"},
                {"label": "Tool time", "value": "3.5s"},
                {"label": "Average TTFT", "value": "0.4s"},
                {"label": "Steps", "value": "2"},
                {"label": "Tokens", "value": "2.0K ↑ · 1.0K ↓"},
                {"label": "Cache", "value": "75%", "tone": "ok"},
                {"label": "Cost", "value": "$0.030"}
            ])
        );
        let missing = MeasuredStep {
            duration_ms: None,
            ttft_ms: None,
            cost_usd: None,
            tokens: None,
            ..step.clone()
        };
        let metrics = measured_turn_metrics(&MeasuredTurn {
            steps: vec![step, missing],
            started_at: None,
            ended_at: Some(5000.0),
            tool_ms: None,
        });
        assert_eq!(
            serde_json::to_value(&metrics).unwrap(),
            json!([
                {"label": "Model", "value": "claude-sonnet"},
                {"label": "Steps", "value": "2"}
            ])
        );
        assert!(
            measured_turn_metrics(&MeasuredTurn {
                steps: Vec::new(),
                started_at: Some(0.0),
                ended_at: Some(1.0),
                tool_ms: Some(0.0),
            })
            .is_empty()
        );
    }

    #[test]
    fn turn_meter_merges_parallel_tools() {
        let mut meter = TurnMeter::default();
        meter.begin(1000.0);
        meter.tool_started("a", 2000.0);
        meter.tool_started("b", 2500.0);
        meter.tool_ended("a", 4000.0);
        meter.tool_ended("b", 3000.0);
        meter.tool_ended("unknown", 4500.0);
        meter.step(
            MeasuredStep {
                model: None,
                tokens: None,
                cost_usd: None,
                duration_ms: None,
                ttft_ms: None,
                ended_at: Some(6000.0),
            },
            6000.0,
        );
        let turn = meter.finish(7000.0);
        assert_eq!(turn.started_at, Some(1000.0));
        assert_eq!(turn.ended_at, Some(7000.0));
        assert_eq!(turn.tool_ms, Some(2000.0));
    }

    #[test]
    fn sanitize_and_model_metric_match_the_fork() {
        let long = "a".repeat(300);
        let metrics = sanitize_metrics(vec![
            AgentMetric::plain("", "x"),
            AgentMetric::plain("label", long.clone()),
        ]);
        assert_eq!(metrics.len(), 1);
        assert_eq!(metrics[0].value.chars().count(), 256);
        let many: Vec<AgentMetric> = (0..40)
            .map(|i| AgentMetric::plain(format!("l{i}"), "v"))
            .collect();
        assert_eq!(sanitize_metrics(many).len(), 32);
        let with_model =
            with_model_metric(vec![AgentMetric::plain("Speed", "~1 tok/s")], Some("m1"));
        assert_eq!(
            serde_json::to_value(&with_model).unwrap(),
            json!([
                {"label": "Model", "value": "m1"},
                {"label": "Speed", "value": "~1 tok/s"}
            ])
        );
        assert_eq!(
            with_model_metric(vec![AgentMetric::plain("model", "own")], Some("m1")),
            vec![AgentMetric::plain("model", "own")]
        );
        let capped = sanitize_metrics(with_model_metric(
            (0..32)
                .map(|i| AgentMetric::plain(format!("m{i}"), "v"))
                .collect(),
            Some("m1"),
        ));
        assert_eq!(capped.len(), MAX_METRICS);
        assert_eq!(capped[0], AgentMetric::plain("Model", "m1"));
        assert_eq!(capped[31].label, "m30");
    }
}
