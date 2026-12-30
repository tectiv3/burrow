//! The loopback control channel a generated Pi extension serves while its
//! session runs: discovery file, Bearer-authenticated POST `/control`, and
//! the keep-alive NDJSON `/events` stream.

use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use burrow_provider::{
    ControlFuture, Image, SessionControl, SubagentControlAction, SubagentControlEntry,
    SubagentControlOutcome, SubagentStatus,
};
use serde_json::{Value, json};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::net::tcp::OwnedReadHalf;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tracing::debug;

pub const CONTROL_DISCOVERY_FILENAME: &str = "paseo-control.json";
pub const CONTROL_DISCOVERY_VERSION: u64 = 1;
pub const CONTROL_HTTP_PATH: &str = "/control";
pub const CONTROL_EVENTS_PATH: &str = "/events";

const DISCOVERY_WAIT: Duration = Duration::from_millis(500);
const DISCOVERY_POLL: Duration = Duration::from_millis(20);
const EVENT_RECONNECT_DELAY: Duration = Duration::from_millis(1_000);
const EVENT_DISCOVERY_TIMEOUT: Duration = Duration::from_millis(1_000);
const EVENT_HEADERS_TIMEOUT: Duration = Duration::from_millis(1_000);
const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const SUBAGENT_LIST_TIMEOUT: Duration = Duration::from_secs(2);
const BG_RUN_STOP_TIMEOUT: Duration = Duration::from_secs(15);
const MAX_RESPONSE_BYTES: usize = 4 * 1024 * 1024;
const MAX_EVENT_BUFFER_BYTES: usize = 4 * 1024 * 1024;
const PI_SUBAGENT_CONTROL_UNAVAILABLE_REASON: &str =
    "Pi subagent control is unavailable: the Pi control endpoint is unavailable";
const PI_BACKGROUND_WORK_UNAVAILABLE_REASON: &str =
    "Pi background work control is unavailable: the Pi control endpoint is unavailable";
const PI_SUBAGENT_CONTROL_REFUSAL_CODES: &[&str] = &[
    "subagent_missing",
    "no_control_channel",
    "no_control_id",
    "unsupported_version",
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ControlError {
    /// The channel is missing, dead, rejected our token, timed out, or
    /// answered something that is not a control response; the caller maps
    /// this to `no_control_channel`.
    Unavailable(String),
    /// A non-2xx response with its JSON `.error` sentence when it had one.
    Request {
        status: u16,
        message: String,
    },
    Other(String),
}

impl ControlError {
    pub fn is_unavailable(&self) -> bool {
        matches!(self, Self::Unavailable(_))
    }
}

impl std::fmt::Display for ControlError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unavailable(message) | Self::Other(message) => f.write_str(message),
            Self::Request { message, .. } => f.write_str(message),
        }
    }
}

impl std::error::Error for ControlError {}

/// Timers for the loopback client. Tests shorten them; production uses the
/// Paseo defaults.
#[derive(Debug, Clone, Copy)]
pub struct ControlTimeouts {
    pub request: Duration,
    pub list: Duration,
    pub bg_run_stop: Duration,
    pub discovery_wait: Duration,
    pub discovery_poll: Duration,
    pub event_reconnect: Duration,
    pub event_discovery: Duration,
    pub event_headers: Duration,
}

impl Default for ControlTimeouts {
    fn default() -> Self {
        Self {
            request: DEFAULT_REQUEST_TIMEOUT,
            list: SUBAGENT_LIST_TIMEOUT,
            bg_run_stop: BG_RUN_STOP_TIMEOUT,
            discovery_wait: DISCOVERY_WAIT,
            discovery_poll: DISCOVERY_POLL,
            event_reconnect: EVENT_RECONNECT_DELAY,
            event_discovery: EVENT_DISCOVERY_TIMEOUT,
            event_headers: EVENT_HEADERS_TIMEOUT,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Discovery {
    port: u16,
    token: String,
}

/// One parsed line of the `/events` NDJSON stream.
#[derive(Debug, Clone, PartialEq)]
pub enum BridgeEvent {
    EntryCapture {
        reason: Option<String>,
        tree_entries: Vec<Value>,
    },
    SubmittedUserEntry {
        entry: Value,
    },
    BackgroundWork {
        items: Vec<Value>,
    },
    SteerReleased {
        id: String,
    },
    Other(Value),
}

impl BridgeEvent {
    pub fn parse(value: &Value) -> Self {
        let items = |key: &str| {
            value[key]
                .as_array()
                .cloned()
                .unwrap_or_default()
                .into_iter()
                .collect()
        };
        match value["type"].as_str() {
            Some("entry_capture") => Self::EntryCapture {
                reason: value["reason"].as_str().map(str::to_string),
                tree_entries: items("treeEntries"),
            },
            Some("submitted_user_entry") => {
                let mut entry = value["entry"].clone();
                if entry["steerId"].is_null()
                    && let Some(steer_id) = value["steerId"].as_str()
                {
                    entry["steerId"] = steer_id.into();
                }
                Self::SubmittedUserEntry { entry }
            }
            Some("background_work") => Self::BackgroundWork {
                items: items("items"),
            },
            Some("steer_released") => Self::SteerReleased {
                id: value["id"].as_str().unwrap_or_default().to_string(),
            },
            _ => Self::Other(value.clone()),
        }
    }
}

/// The Rust side of the generated Pi extension's loopback control channel.
#[derive(Debug)]
pub struct PiControlClient {
    discovery_file: PathBuf,
    timeouts: ControlTimeouts,
    ever_connected: AtomicBool,
    closed: AtomicBool,
    closed_tx: watch::Sender<bool>,
}

impl PiControlClient {
    pub fn new(discovery_file: impl Into<PathBuf>) -> Self {
        Self {
            discovery_file: discovery_file.into(),
            timeouts: ControlTimeouts::default(),
            ever_connected: AtomicBool::new(false),
            closed: AtomicBool::new(false),
            closed_tx: watch::channel(false).0,
        }
    }

    pub fn with_timeouts(mut self, timeouts: ControlTimeouts) -> Self {
        self.timeouts = timeouts;
        self
    }

    pub fn discovery_file(&self) -> &Path {
        &self.discovery_file
    }

    pub fn close(&self) {
        if !self.closed.swap(true, Ordering::SeqCst) {
            self.closed_tx.send_replace(true);
        }
    }

    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }

    /// One raw control request, with the caller's timeout starting once
    /// discovery has resolved.
    pub async fn request(&self, body: Value, timeout: Duration) -> Result<Value, ControlError> {
        if self.is_closed() {
            return Err(ControlError::Unavailable("Pi control client closed".into()));
        }
        let mut rx = self.closed_tx.subscribe();
        let discovery = tokio::select! {
            biased;
            _ = wait_closed(&mut rx) => {
                return Err(ControlError::Unavailable("Pi control client closed".into()));
            }
            result = self.resolve_discovery(timeout) => result?,
        };
        tokio::select! {
            biased;
            _ = wait_closed(&mut rx) => {
                Err(ControlError::Unavailable("Pi control client closed".into()))
            }
            result = tokio::time::timeout(timeout.max(Duration::from_millis(1)), self.post(&discovery, &body)) => {
                match result {
                    Ok(result) => result,
                    Err(_) => Err(ControlError::Unavailable("Pi control request timed out".into())),
                }
            }
        }
    }

    pub async fn list_subagent_controls(&self) -> Result<Vec<SubagentControlEntry>, ControlError> {
        match self.list_subagent_controls_inner().await {
            Err(error) => Err(error),
            Ok(reply) => list_entries(&reply),
        }
    }

    async fn list_subagent_controls_inner(&self) -> Result<Value, ControlError> {
        match self
            .request(
                json!({"op": "subagent_control", "action": "list"}),
                self.timeouts.list,
            )
            .await
        {
            Err(ControlError::Unavailable(_)) => Err(ControlError::Unavailable(
                PI_SUBAGENT_CONTROL_UNAVAILABLE_REASON.into(),
            )),
            other => other,
        }
    }

    pub async fn control_subagent(
        &self,
        action: SubagentControlAction,
        control_id: &str,
    ) -> SubagentControlOutcome {
        let body = json!({
            "op": "subagent_control",
            "action": action.as_str(),
            "id": control_id,
        });
        let raw = match self.request(body, self.timeouts.request).await {
            Ok(raw) => raw,
            Err(ControlError::Unavailable(_)) => {
                return SubagentControlOutcome::Refused {
                    id: control_id.to_string(),
                    code: Some("no_control_channel".into()),
                    reason: PI_SUBAGENT_CONTROL_UNAVAILABLE_REASON.into(),
                };
            }
            Err(error) => {
                return SubagentControlOutcome::Refused {
                    id: control_id.to_string(),
                    code: None,
                    reason: error.to_string(),
                };
            }
        };
        match parse_subagent_reply(&raw) {
            SubagentControlReply::Refused { id, code, reason } => {
                SubagentControlOutcome::Refused { id, code, reason }
            }
            SubagentControlReply::Outcome { id, status } => match status {
                Some(status) => SubagentControlOutcome::Ok { id, status },
                None => SubagentControlOutcome::Refused {
                    id,
                    code: None,
                    reason: "Pi subagent control returned an unrecognised result".into(),
                },
            },
            SubagentControlReply::Runs(_) => SubagentControlOutcome::Refused {
                id: control_id.to_string(),
                code: None,
                reason: "Pi subagent control returned a run listing".into(),
            },
        }
    }

    pub async fn stop_background_work(&self, id: &str) -> Result<(), String> {
        let raw = self
            .request(
                json!({"op": "bg_run_stop", "id": id}),
                self.timeouts.bg_run_stop,
            )
            .await
            .map_err(|error| match error {
                ControlError::Unavailable(_) => PI_BACKGROUND_WORK_UNAVAILABLE_REASON.to_string(),
                other => other.to_string(),
            })?;
        if raw["ok"] == true {
            return Ok(());
        }
        Err(raw["reason"]
            .as_str()
            .unwrap_or("Pi background work control returned no answer")
            .to_string())
    }

    pub async fn steer_queue(
        &self,
        id: &str,
        text: &str,
        images: &[Image],
    ) -> Result<bool, ControlError> {
        let images: Vec<Value> = images
            .iter()
            .map(|image| json!({"type": "image", "data": image.data, "mimeType": image.mime_type}))
            .collect();
        let raw = self
            .request(
                json!({"op": "steer_queue", "id": id, "text": text, "images": images}),
                self.timeouts.request,
            )
            .await?;
        raw["queued"].as_bool().ok_or_else(|| {
            ControlError::Other("Pi steer queue returned an unrecognised result".into())
        })
    }

    pub async fn steer_withdraw(&self, id: &str) -> Result<bool, ControlError> {
        let raw = self
            .request(
                json!({"op": "steer_withdraw", "id": id}),
                self.timeouts.request,
            )
            .await?;
        raw["withdrawn"].as_bool().ok_or_else(|| {
            ControlError::Other("Pi steer withdraw returned an unrecognised result".into())
        })
    }

    pub async fn steer_clear(&self) -> Result<bool, ControlError> {
        let raw = self
            .request(json!({"op": "steer_clear"}), self.timeouts.request)
            .await?;
        raw["cleared"].as_bool().ok_or_else(|| {
            ControlError::Other("Pi steer clear returned an unrecognised result".into())
        })
    }

    pub async fn capture_entries(&self, reason: &str) -> Result<Vec<Value>, ControlError> {
        let raw = self
            .request(
                json!({"op": "capture_entries", "reason": reason}),
                self.timeouts.request,
            )
            .await?;
        Ok(raw["treeEntries"].as_array().cloned().unwrap_or_default())
    }

    pub async fn navigate_tree(&self, target_id: &str) -> Result<Value, ControlError> {
        self.request(
            json!({"op": "navigate_tree", "targetId": target_id}),
            self.timeouts.request,
        )
        .await
    }

    /// Starts reading `/events`, reconnecting every `event_reconnect` and
    /// skipping lines that are not JSON. Ends when the client is closed or
    /// the receiver is dropped.
    pub fn subscribe_events(self: &Arc<Self>) -> (mpsc::UnboundedReceiver<Value>, JoinHandle<()>) {
        let (tx, rx) = mpsc::unbounded_channel();
        let client = self.clone();
        let handle = tokio::spawn(async move { client.event_loop(tx).await });
        (rx, handle)
    }

    async fn event_loop(self: Arc<Self>, tx: mpsc::UnboundedSender<Value>) {
        let mut closed = self.closed_tx.subscribe();
        loop {
            if self.is_closed() || *closed.borrow() || tx.is_closed() {
                break;
            }
            let discovery = match tokio::select! {
                biased;
                _ = wait_closed(&mut closed) => return,
                result = self.resolve_discovery(self.timeouts.event_discovery) => result,
            } {
                Ok(discovery) => discovery,
                Err(error) => {
                    debug!(%error, "Pi control event stream discovery unavailable");
                    if !self
                        .sleep_or_closed(&mut closed, self.timeouts.event_reconnect)
                        .await
                    {
                        break;
                    }
                    continue;
                }
            };
            match tokio::select! {
                biased;
                _ = wait_closed(&mut closed) => return,
                result = tokio::time::timeout(
                    self.timeouts.event_headers,
                    self.open_event_stream(&discovery),
                ) => match result {
                    Ok(result) => result,
                    Err(_) => Err(ControlError::Unavailable(
                        "Pi control event stream timed out while opening".into(),
                    )),
                },
            } {
                Ok((200, mut body)) => {
                    let mut pending = Vec::new();
                    loop {
                        let mut chunk = Vec::new();
                        let read = tokio::select! {
                            biased;
                            _ = wait_closed(&mut closed) => return,
                            result = body.read_more(&mut chunk, 64 * 1024) => result,
                        };
                        match read {
                            Ok(0) => break,
                            Ok(_) => {
                                pending.extend_from_slice(&chunk);
                                while let Some(pos) = pending.iter().position(|b| *b == b'\n') {
                                    let line: Vec<u8> = pending.drain(..=pos).collect();
                                    let text = String::from_utf8_lossy(&line);
                                    let text = text.trim();
                                    if text.is_empty() {
                                        continue;
                                    }
                                    match serde_json::from_str::<Value>(text) {
                                        Ok(event) => {
                                            if tx.send(event).is_err() {
                                                return;
                                            }
                                        }
                                        Err(_) => {
                                            debug!("skipping malformed Pi control event line")
                                        }
                                    }
                                }
                                if pending.len() > MAX_EVENT_BUFFER_BYTES {
                                    pending.clear();
                                    break;
                                }
                            }
                            Err(error) => {
                                debug!(%error, "Pi control event stream disconnected");
                                break;
                            }
                        }
                    }
                }
                Ok((status, _)) => {
                    debug!(status, "Pi control event stream refused");
                }
                Err(error) => {
                    debug!(%error, "Pi control event stream failed");
                }
            }
            if self.is_closed() || tx.is_closed() {
                break;
            }
            if !self
                .sleep_or_closed(&mut closed, self.timeouts.event_reconnect)
                .await
            {
                break;
            }
        }
    }

    async fn sleep_or_closed(&self, closed: &mut watch::Receiver<bool>, delay: Duration) -> bool {
        tokio::select! {
            biased;
            _ = wait_closed(closed) => false,
            _ = tokio::time::sleep(delay) => !self.is_closed(),
        }
    }

    async fn resolve_discovery(&self, timeout: Duration) -> Result<Discovery, ControlError> {
        if self.is_closed() {
            return Err(ControlError::Unavailable("Pi control client closed".into()));
        }
        let wait = if self.ever_connected.load(Ordering::SeqCst) {
            Duration::ZERO
        } else {
            self.timeouts
                .discovery_wait
                .min(timeout.max(Duration::from_millis(1)))
        };
        let deadline = Instant::now() + wait;
        loop {
            match self.read_discovery().await {
                Ok(discovery) => {
                    self.ever_connected.store(true, Ordering::SeqCst);
                    return Ok(discovery);
                }
                Err(error @ ControlError::Unavailable(_)) => {
                    let now = Instant::now();
                    if now >= deadline {
                        return Err(error);
                    }
                    let delay = self.timeouts.discovery_poll.min(deadline - now);
                    tokio::time::sleep(delay).await;
                }
                Err(other) => return Err(other),
            }
        }
    }

    async fn read_discovery(&self) -> Result<Discovery, ControlError> {
        let path = self.discovery_file.clone();
        let read = tokio::task::spawn_blocking(move || std::fs::read_to_string(path)).await;
        let text = match read {
            Ok(Ok(text)) => text,
            Ok(Err(error)) if error.kind() == io::ErrorKind::NotFound => {
                return Err(ControlError::Unavailable(
                    "Pi control discovery file is unavailable".into(),
                ));
            }
            Ok(Err(error)) => return Err(map_io_error(error)),
            Err(error) => return Err(ControlError::Other(error.to_string())),
        };
        let value: Value = match serde_json::from_str(&text) {
            Ok(value) => value,
            Err(_) => {
                return Err(ControlError::Unavailable(
                    "Pi control discovery file is invalid".into(),
                ));
            }
        };
        parse_discovery(&value)
            .ok_or_else(|| ControlError::Unavailable("Pi control discovery file is invalid".into()))
    }

    async fn post(&self, discovery: &Discovery, body: &Value) -> Result<Value, ControlError> {
        let payload = serde_json::to_vec(body).unwrap_or_else(|_| b"{}".to_vec());
        let host = format!("127.0.0.1:{}", discovery.port);
        let head = format!(
            "POST {CONTROL_HTTP_PATH} HTTP/1.1\r\nHost: {host}\r\nAuthorization: Bearer {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            discovery.token,
            payload.len()
        );
        let future = async {
            let stream = TcpStream::connect((std::net::Ipv4Addr::LOCALHOST, discovery.port))
                .await
                .map_err(map_io_error)?;
            let _ = stream.set_nodelay(true);
            let (read, mut write) = stream.into_split();
            write
                .write_all(head.as_bytes())
                .await
                .map_err(map_io_error)?;
            write.write_all(&payload).await.map_err(map_io_error)?;
            write.flush().await.map_err(map_io_error)?;
            let mut reader = BufReader::new(read);
            let (status, headers) = read_response_head(&mut reader).await?;
            let mode = body_mode(&headers);
            let mut body = HttpBody { reader, mode };
            let mut bytes = Vec::new();
            loop {
                let budget = (MAX_RESPONSE_BYTES + 1).saturating_sub(bytes.len());
                let n = body.read_more(&mut bytes, budget).await?;
                if bytes.len() > MAX_RESPONSE_BYTES {
                    return Err(ControlError::Unavailable(
                        "Pi control response was too large".into(),
                    ));
                }
                if n == 0 {
                    break;
                }
            }
            if status == 401 || status == 403 {
                return Err(ControlError::Unavailable(
                    "Pi control channel rejected the token".into(),
                ));
            }
            if !(200..300).contains(&status) {
                let mut message = format!("Pi control request failed with status {status}");
                if let Ok(parsed) = serde_json::from_slice::<Value>(&bytes)
                    && let Some(error) = parsed["error"].as_str()
                {
                    message = error.to_string();
                }
                return Err(ControlError::Request { status, message });
            }
            serde_json::from_slice::<Value>(&bytes)
                .map_err(|_| ControlError::Unavailable("Pi control response was not JSON".into()))
        };
        future.await
    }

    async fn open_event_stream(
        &self,
        discovery: &Discovery,
    ) -> Result<(u16, HttpBody<BufReader<OwnedReadHalf>>), ControlError> {
        let host = format!("127.0.0.1:{}", discovery.port);
        let head = format!(
            "GET {CONTROL_EVENTS_PATH} HTTP/1.1\r\nHost: {host}\r\nAuthorization: Bearer {}\r\nAccept: application/x-ndjson\r\nConnection: keep-alive\r\n\r\n",
            discovery.token
        );
        let stream = TcpStream::connect((std::net::Ipv4Addr::LOCALHOST, discovery.port))
            .await
            .map_err(map_io_error)?;
        let _ = stream.set_nodelay(true);
        let (read, mut write) = stream.into_split();
        write
            .write_all(head.as_bytes())
            .await
            .map_err(map_io_error)?;
        write.flush().await.map_err(map_io_error)?;
        let mut reader = BufReader::new(read);
        let (status, headers) = read_response_head(&mut reader).await?;
        let mode = body_mode(&headers);
        Ok((status, HttpBody { reader, mode }))
    }
}

impl SessionControl for PiControlClient {
    fn list_subagent_controls(
        &self,
    ) -> ControlFuture<'_, Result<Vec<SubagentControlEntry>, String>> {
        Box::pin(async move {
            PiControlClient::list_subagent_controls(self)
                .await
                .map_err(|error| error.to_string())
        })
    }

    fn control_subagent(
        &self,
        action: SubagentControlAction,
        control_id: &str,
    ) -> ControlFuture<'_, SubagentControlOutcome> {
        let control_id = control_id.to_string();
        Box::pin(async move { PiControlClient::control_subagent(self, action, &control_id).await })
    }

    fn steer_queue(
        &self,
        id: &str,
        text: &str,
        images: Vec<Image>,
    ) -> ControlFuture<'_, Result<bool, String>> {
        let id = id.to_string();
        let text = text.to_string();
        Box::pin(async move {
            PiControlClient::steer_queue(self, &id, &text, &images)
                .await
                .map_err(|error| error.to_string())
        })
    }

    fn steer_withdraw(&self, id: &str) -> ControlFuture<'_, Result<bool, String>> {
        let id = id.to_string();
        Box::pin(async move {
            PiControlClient::steer_withdraw(self, &id)
                .await
                .map_err(|error| error.to_string())
        })
    }

    fn steer_clear(&self) -> ControlFuture<'_, Result<bool, String>> {
        Box::pin(async move {
            PiControlClient::steer_clear(self)
                .await
                .map_err(|error| error.to_string())
        })
    }
}

#[derive(Debug)]
enum SubagentControlReply {
    Runs(Vec<Value>),
    Outcome {
        id: String,
        status: Option<SubagentStatus>,
    },
    Refused {
        id: String,
        code: Option<String>,
        reason: String,
    },
}

fn parse_subagent_reply(raw: &Value) -> SubagentControlReply {
    let Some(object) = raw.as_object() else {
        return SubagentControlReply::Refused {
            id: String::new(),
            code: None,
            reason: "Pi subagent control returned no answer".into(),
        };
    };
    let id = object
        .get("id")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    if object.get("ok").and_then(Value::as_bool) != Some(true) {
        let code = object
            .get("code")
            .and_then(Value::as_str)
            .filter(|code| PI_SUBAGENT_CONTROL_REFUSAL_CODES.contains(code))
            .map(str::to_string);
        let reason = object
            .get("reason")
            .and_then(Value::as_str)
            .unwrap_or("Pi subagent control failed")
            .to_string();
        return SubagentControlReply::Refused { id, code, reason };
    }
    if let Some(runs) = object.get("runs").and_then(Value::as_array) {
        return SubagentControlReply::Runs(runs.clone());
    }
    let status = object
        .get("status")
        .and_then(Value::as_str)
        .and_then(parse_subagent_status);
    SubagentControlReply::Outcome { id, status }
}

fn list_entries(reply: &Value) -> Result<Vec<SubagentControlEntry>, ControlError> {
    match parse_subagent_reply(reply) {
        SubagentControlReply::Runs(runs) => {
            let mut entries = Vec::new();
            for run in runs {
                let Some(object) = run.as_object() else {
                    continue;
                };
                let Some(id) = object.get("id").and_then(Value::as_str) else {
                    continue;
                };
                let Some(status) = object
                    .get("status")
                    .and_then(Value::as_str)
                    .and_then(parse_subagent_status)
                else {
                    continue;
                };
                let capabilities = object
                    .get("capabilities")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                    .filter(|value| matches!(*value, "stop" | "background"))
                    .map(str::to_string)
                    .collect();
                entries.push(SubagentControlEntry {
                    id: id.to_string(),
                    status,
                    capabilities,
                });
            }
            Ok(entries)
        }
        SubagentControlReply::Refused { reason, .. } => Err(ControlError::Unavailable(reason)),
        SubagentControlReply::Outcome { .. } => Err(ControlError::Unavailable(
            "Pi subagent control returned no run listing".into(),
        )),
    }
}

fn parse_subagent_status(value: &str) -> Option<SubagentStatus> {
    Some(match value {
        "running" => SubagentStatus::Running,
        "completed" => SubagentStatus::Completed,
        "failed" => SubagentStatus::Failed,
        "canceled" => SubagentStatus::Canceled,
        _ => return None,
    })
}

fn parse_discovery(value: &Value) -> Option<Discovery> {
    let object = value.as_object()?;
    if object.get("version")?.as_u64()? != CONTROL_DISCOVERY_VERSION {
        return None;
    }
    let port = object.get("port")?.as_u64()?;
    if !(1..=u16::MAX as u64).contains(&port) {
        return None;
    }
    let token = object.get("token")?.as_str()?;
    if token.is_empty() || token.contains(['\r', '\n']) {
        return None;
    }
    Some(Discovery {
        port: port as u16,
        token: token.to_string(),
    })
}

fn map_io_error(error: io::Error) -> ControlError {
    if is_unavailable_io(&error) {
        let message = if error.kind() == io::ErrorKind::TimedOut
            || error.raw_os_error() == Some(60)
            || error.raw_os_error() == Some(110)
        {
            "Pi control request timed out".to_string()
        } else {
            error.to_string()
        };
        ControlError::Unavailable(message)
    } else {
        ControlError::Other(error.to_string())
    }
}

fn is_unavailable_io(error: &io::Error) -> bool {
    if let Some(code) = error.raw_os_error() {
        // ENOENT, ECONNREFUSED, ECONNRESET, EPIPE, EHOSTUNREACH, ENETUNREACH,
        // EADDRNOTAVAIL and ETIMEDOUT on macOS and Linux.
        if matches!(
            code,
            2 | 61 | 54 | 32 | 65 | 51 | 49 | 60 | 111 | 104 | 113 | 101 | 99 | 110
        ) {
            return true;
        }
    }
    matches!(
        error.kind(),
        io::ErrorKind::NotFound
            | io::ErrorKind::ConnectionRefused
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::BrokenPipe
            | io::ErrorKind::TimedOut
            | io::ErrorKind::UnexpectedEof
            | io::ErrorKind::InvalidData
    )
}

async fn wait_closed(closed: &mut watch::Receiver<bool>) {
    if *closed.borrow() {
        return;
    }
    let _ = closed.wait_for(|closed| *closed).await;
}

async fn read_line_bytes<R: AsyncBufRead + Unpin>(
    reader: &mut R,
    out: &mut Vec<u8>,
    limit: usize,
) -> io::Result<usize> {
    out.clear();
    loop {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            return Ok(out.len());
        }
        let newline = available.iter().position(|byte| *byte == b'\n');
        let take = newline.map_or(available.len(), |position| position + 1);
        if out.len() + take > limit {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "HTTP header or chunk line too long",
            ));
        }
        out.extend_from_slice(&available[..take]);
        reader.consume(take);
        if newline.is_some() {
            return Ok(out.len());
        }
    }
}

async fn read_response_head<R: AsyncBufRead + Unpin>(
    reader: &mut R,
) -> Result<(u16, HashMap<String, String>), ControlError> {
    let mut line = Vec::new();
    let read = read_line_bytes(reader, &mut line, 8192)
        .await
        .map_err(map_io_error)?;
    if read == 0 {
        return Err(ControlError::Unavailable(
            "Pi control endpoint closed the connection".into(),
        ));
    }
    let status_line = String::from_utf8_lossy(&line);
    let mut parts = status_line.split_whitespace();
    let _version = parts.next();
    let status = parts
        .next()
        .and_then(|code| code.parse::<u16>().ok())
        .ok_or_else(|| {
            ControlError::Unavailable("Pi control response had no HTTP status".into())
        })?;
    let mut headers = HashMap::new();
    loop {
        let read = read_line_bytes(reader, &mut line, 8192)
            .await
            .map_err(map_io_error)?;
        if read == 0 {
            return Err(ControlError::Unavailable(
                "Pi control response ended inside its headers".into(),
            ));
        }
        let text = String::from_utf8_lossy(&line);
        let text = text.trim_end_matches(['\r', '\n']);
        if text.is_empty() {
            break;
        }
        if let Some((name, value)) = text.split_once(':') {
            headers.insert(name.trim().to_ascii_lowercase(), value.trim().to_string());
        }
    }
    Ok((status, headers))
}

enum ChunkState {
    Size,
    Data(u64),
    DataCrlf,
    Trailers,
}

enum BodyMode {
    Length(u64),
    Chunked(ChunkState),
    Eof,
}

fn body_mode(headers: &HashMap<String, String>) -> BodyMode {
    if headers
        .get("transfer-encoding")
        .is_some_and(|value| value.to_ascii_lowercase().contains("chunked"))
    {
        return BodyMode::Chunked(ChunkState::Size);
    }
    if let Some(length) = headers
        .get("content-length")
        .and_then(|value| value.trim().parse::<u64>().ok())
    {
        return BodyMode::Length(length);
    }
    BodyMode::Eof
}

struct HttpBody<R> {
    reader: R,
    mode: BodyMode,
}

impl<R: AsyncBufRead + Unpin> HttpBody<R> {
    async fn read_more(&mut self, out: &mut Vec<u8>, max: usize) -> Result<usize, ControlError> {
        if max == 0 {
            return Ok(0);
        }
        loop {
            match &mut self.mode {
                BodyMode::Length(remaining) => {
                    if *remaining == 0 {
                        return Ok(0);
                    }
                    let available = self.reader.fill_buf().await.map_err(map_io_error)?;
                    if available.is_empty() {
                        return Ok(0);
                    }
                    let take = available
                        .len()
                        .min(max)
                        .min(usize::try_from(*remaining).unwrap_or(usize::MAX));
                    out.extend_from_slice(&available[..take]);
                    self.reader.consume(take);
                    *remaining -= take as u64;
                    return Ok(take);
                }
                BodyMode::Chunked(state) => match state {
                    ChunkState::Size => {
                        let mut line = Vec::new();
                        let read = read_line_bytes(&mut self.reader, &mut line, 1024)
                            .await
                            .map_err(map_io_error)?;
                        if read == 0 {
                            return Ok(0);
                        }
                        let text = String::from_utf8_lossy(&line);
                        let size = text
                            .trim()
                            .split(';')
                            .next()
                            .and_then(|hex| u64::from_str_radix(hex.trim(), 16).ok())
                            .ok_or_else(|| {
                                ControlError::Unavailable(
                                    "Pi control response had a bad chunk size".into(),
                                )
                            })?;
                        if size == 0 {
                            *state = ChunkState::Trailers;
                        } else {
                            *state = ChunkState::Data(size);
                        }
                    }
                    ChunkState::Data(remaining) => {
                        let available = self.reader.fill_buf().await.map_err(map_io_error)?;
                        if available.is_empty() {
                            return Err(ControlError::Unavailable(
                                "Pi control response ended in a chunk".into(),
                            ));
                        }
                        let take = available
                            .len()
                            .min(max)
                            .min(usize::try_from(*remaining).unwrap_or(usize::MAX));
                        out.extend_from_slice(&available[..take]);
                        self.reader.consume(take);
                        *remaining -= take as u64;
                        if *remaining == 0 {
                            *state = ChunkState::DataCrlf;
                        }
                        return Ok(take);
                    }
                    ChunkState::DataCrlf => {
                        let mut line = Vec::new();
                        let read = read_line_bytes(&mut self.reader, &mut line, 4)
                            .await
                            .map_err(map_io_error)?;
                        if read == 0 {
                            return Ok(0);
                        }
                        *state = ChunkState::Size;
                    }
                    ChunkState::Trailers => {
                        let mut line = Vec::new();
                        let read = read_line_bytes(&mut self.reader, &mut line, 8192)
                            .await
                            .map_err(map_io_error)?;
                        if read == 0 {
                            self.mode = BodyMode::Eof;
                            return Ok(0);
                        }
                        let text = String::from_utf8_lossy(&line);
                        if text.trim().is_empty() {
                            self.mode = BodyMode::Eof;
                            return Ok(0);
                        }
                    }
                },
                BodyMode::Eof => {
                    let available = self.reader.fill_buf().await.map_err(map_io_error)?;
                    if available.is_empty() {
                        return Ok(0);
                    }
                    let take = available.len().min(max);
                    out.extend_from_slice(&available[..take]);
                    self.reader.consume(take);
                    return Ok(take);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn discovery_validation_matches_the_contract() {
        let valid = json!({"version": 1, "port": 1234, "token": "abc", "pid": 5});
        assert_eq!(
            parse_discovery(&valid),
            Some(Discovery {
                port: 1234,
                token: "abc".into()
            })
        );
        for invalid in [
            json!({"version": 2, "port": 1234, "token": "abc"}),
            json!({"version": 1, "port": 0, "token": "abc"}),
            json!({"version": 1, "port": 65536, "token": "abc"}),
            json!({"version": 1, "port": "1234", "token": "abc"}),
            json!({"version": 1, "port": 1234.5, "token": "abc"}),
            json!({"version": 1, "port": 1234, "token": ""}),
            json!({"version": 1, "port": 1234}),
            json!([]),
        ] {
            assert_eq!(parse_discovery(&invalid), None, "{invalid}");
        }
    }

    #[test]
    fn socket_errors_map_to_unavailable() {
        for code in [2, 61, 54, 32, 65, 51, 49, 60, 111, 104, 113, 101, 99, 110] {
            let error = io::Error::from_raw_os_error(code);
            assert!(
                matches!(map_io_error(error), ControlError::Unavailable(_)),
                "{code}"
            );
        }
        let permission = io::Error::from_raw_os_error(13);
        assert!(matches!(map_io_error(permission), ControlError::Other(_)));
        let malformed = io::Error::new(io::ErrorKind::InvalidData, "bad protocol line");
        assert!(matches!(
            map_io_error(malformed),
            ControlError::Unavailable(_)
        ));
    }

    #[test]
    fn subagent_reply_parsing_checks_every_field() {
        let entries = list_entries(&json!({
            "ok": true,
            "runs": [
                {"id": "run-1", "status": "running", "capabilities": ["stop", "background"]},
                {"id": "run-2", "status": "completed", "capabilities": ["bogus"]},
                {"id": "bad", "status": "active"},
                {"status": "running"},
            ]
        }))
        .unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].capabilities, vec!["stop", "background"]);
        assert!(entries[1].capabilities.is_empty());

        match parse_subagent_reply(&json!({
            "ok": false, "id": "run-1", "code": "unsupported_version",
            "reason": "Pi subagent control does not support protocol version 2",
        })) {
            SubagentControlReply::Refused { id, code, reason } => {
                assert_eq!(id, "run-1");
                assert_eq!(code.as_deref(), Some("unsupported_version"));
                assert_eq!(
                    reason,
                    "Pi subagent control does not support protocol version 2"
                );
            }
            other => panic!("{other:?}"),
        }
        match parse_subagent_reply(
            &json!({"ok": false, "id": "run-1", "code": "other", "reason": "no"}),
        ) {
            SubagentControlReply::Refused { code, .. } => assert_eq!(code, None),
            other => panic!("{other:?}"),
        }
        match parse_subagent_reply(&json!({"ok": true, "id": "run-1", "status": "canceled"})) {
            SubagentControlReply::Outcome { id, status, .. } => {
                assert_eq!(id, "run-1");
                assert_eq!(status, Some(SubagentStatus::Canceled));
            }
            other => panic!("{other:?}"),
        }
    }
}
