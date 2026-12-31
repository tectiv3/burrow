//! One client socket: hello, dispatch, subscriptions, lease, backpressure.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::SystemTime;

use burrow_protocol::access::AccessMode;
use burrow_protocol::codes::{OUTBOUND_HIGH_WATER_BYTES, close};
use burrow_protocol::envelope::{
    HELLO_PROOF, HelloProof, Inbound, InboundError, RejectReason, hello_challenge,
    hello_rejected_with, parse_inbound, pong, status_error,
};
use burrow_protocol::file_transfer;
use burrow_protocol::frame_transport::{
    DIRECT_WEBSOCKET_FRAME_BYTES, FrameTransport, TransportFrame,
};
use burrow_protocol::hello::{ClientType, Hello, capability};
use futures_util::stream::{SplitSink, SplitStream};
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use tokio::sync::{broadcast, mpsc, watch};
use tokio::task::JoinHandle;
use tokio::time::{Instant, MissedTickBehavior, sleep_until, timeout};
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tracing::{debug, info, warn};

use crate::access_requests::AccessCaller;
use crate::access_store::{
    AccessError, AccessRoute, OWNER_ACCOUNT_ID, OWNER_PERMISSIONS, ProvenDevice,
    SavedDeviceCredential,
};
use crate::agent_requests::ClientShape;
use crate::auth::{
    Admission, AuthMethod, PasswordAttemptResult, credential_matches, password_source_key,
    route_for,
};
use crate::connections::{CloseSignal, ConnectionView};
use crate::daemon::Daemon;
use crate::device_auth::{
    generate_nonce, is_valid_ed25519_public_key_b64, verify_device_auth_challenge,
};
use crate::handlers;
use crate::server::HeaderAuth;
use crate::subscriptions::Subscriptions;

type Socket = WebSocketStream<burrow_tls::Conn>;

enum Out {
    Text(String),
    Binary(Vec<u8>),
    Close(u16, String),
}

/// The outbound queue shared by the connection and tasks that send their own
/// frames. Chunked sequences are enqueued under one lock so another sender
/// never interleaves between a logical message's chunks.
#[derive(Clone)]
struct RawSender {
    tx: mpsc::UnboundedSender<Out>,
    queued: Arc<AtomicUsize>,
    chunking: Arc<AtomicBool>,
    send_lock: Arc<Mutex<()>>,
}

impl RawSender {
    fn new(tx: mpsc::UnboundedSender<Out>, queued: Arc<AtomicUsize>) -> Self {
        Self {
            tx,
            queued,
            chunking: Arc::new(AtomicBool::new(false)),
            send_lock: Arc::new(Mutex::new(())),
        }
    }

    fn set_chunking(&self, enabled: bool) {
        self.chunking.store(enabled, Ordering::Release);
    }

    fn chunking(&self) -> bool {
        self.chunking.load(Ordering::Acquire)
    }

    fn push(&self, out: Out) -> bool {
        let len = match &out {
            Out::Text(text) => text.len(),
            Out::Binary(bytes) => bytes.len(),
            Out::Close(..) => 0,
        };
        if len > 0 {
            self.queued.fetch_add(len, Ordering::AcqRel);
        }
        if self.tx.send(out).is_err() {
            if len > 0 {
                self.queued.fetch_sub(len, Ordering::AcqRel);
            }
            return false;
        }
        true
    }

    fn enqueue_text(&self, text: String, enforce_limit: bool) -> bool {
        let _guard = self.send_lock.lock().unwrap_or_else(|p| p.into_inner());
        if enforce_limit
            && self
                .queued
                .load(Ordering::Acquire)
                .saturating_add(text.len())
                > OUTBOUND_HIGH_WATER_BYTES
        {
            return false;
        }
        if !self.chunking() {
            return self.push(Out::Text(text));
        }
        let transport = FrameTransport::new(true);
        match transport.encode_outbound(TransportFrame::Text(text), DIRECT_WEBSOCKET_FRAME_BYTES) {
            Ok(frames) => frames.into_iter().all(|frame| match frame {
                TransportFrame::Text(text) => self.push(Out::Text(text)),
                TransportFrame::Binary(bytes) => self.push(Out::Binary(bytes)),
            }),
            Err(err) => {
                warn!(%err, "outbound text frame dropped");
                false
            }
        }
    }

    fn enqueue_binary(&self, bytes: Vec<u8>, enforce_limit: bool) -> bool {
        let _guard = self.send_lock.lock().unwrap_or_else(|p| p.into_inner());
        if enforce_limit
            && self
                .queued
                .load(Ordering::Acquire)
                .saturating_add(bytes.len())
                > OUTBOUND_HIGH_WATER_BYTES
        {
            return false;
        }
        if !self.chunking() {
            return self.push(Out::Binary(bytes));
        }
        let transport = FrameTransport::new(true);
        match transport.encode_outbound(TransportFrame::Binary(bytes), DIRECT_WEBSOCKET_FRAME_BYTES)
        {
            Ok(frames) => frames.into_iter().all(|frame| match frame {
                TransportFrame::Text(text) => self.push(Out::Text(text)),
                TransportFrame::Binary(bytes) => self.push(Out::Binary(bytes)),
            }),
            Err(err) => {
                warn!(%err, "outbound binary frame dropped");
                false
            }
        }
    }

    fn send_close(&self, code: u16, reason: String) {
        let _guard = self.send_lock.lock().unwrap_or_else(|p| p.into_inner());
        let _ = self.tx.send(Out::Close(code, reason));
    }
}

/// Another way onto a connection's outbound queue, in order with its
/// replies: for terminal streams, which send their own frames, binary ones
/// too, from their tasks. Bytes count toward the queue as the session's own
/// do, and [`Frames::queued`] says how many wait, so a stream can fall
/// back to a snapshot rather than overflow the socket.
#[derive(Clone)]
pub struct Frames {
    raw: RawSender,
}

impl std::fmt::Debug for Frames {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Frames")
            .field("queued", &self.queued())
            .finish()
    }
}

impl Frames {
    pub fn text(&self, frame: &Value) {
        let _ = self.raw.enqueue_text(frame.to_string(), false);
    }

    pub fn binary(&self, bytes: Vec<u8>) {
        let _ = self.raw.enqueue_binary(bytes, false);
    }

    /// Bytes queued and not yet written.
    pub fn queued(&self) -> usize {
        self.raw.queued.load(Ordering::Acquire)
    }

    /// Whether the socket is gone.
    pub fn closed(&self) -> bool {
        self.raw.tx.is_closed()
    }
}

/// The socket's outbound queue. Bytes count from enqueue until the frame is
/// written, which stands in for Node's `bufferedAmount`.
struct Outbox {
    raw: RawSender,
    overflowed: bool,
    /// The client knows the workspace status `waiting`.
    waiting_status: bool,
}

/// `frame` for a client that does not know the workspace status `waiting`,
/// when it has one: Paseo's clients before 0.21 drop a workspace with a
/// status they do not know, and showed this state as `running`
/// (`workspace-waiting-status-compat.ts`).
fn waiting_as_running(frame: &Value) -> Option<Value> {
    let message = &frame["message"];
    let kind = message["type"].as_str()?;
    if !kind.contains("workspace") && kind != "open_project_response" {
        return None;
    }
    let waits = |workspace: &Value| workspace["status"] == "waiting";
    let payload = &message["payload"];
    let entries = payload["entries"].as_array().map_or(&[][..], Vec::as_slice);
    if !waits(&payload["workspace"]) && !entries.iter().any(waits) {
        return None;
    }
    let mut frame = frame.clone();
    let payload = &mut frame["message"]["payload"];
    if waits(&payload["workspace"]) {
        payload["workspace"]["status"] = "running".into();
    }
    if let Some(entries) = payload["entries"].as_array_mut() {
        for workspace in entries.iter_mut().filter(|w| waits(w)) {
            workspace["status"] = "running".into();
        }
    }
    Some(frame)
}

impl Outbox {
    fn send(&mut self, frame: &Value) {
        let older = (!self.waiting_status)
            .then(|| waiting_as_running(frame))
            .flatten();
        let text = older.as_ref().unwrap_or(frame).to_string();
        if !self.raw.enqueue_text(text, true) {
            self.overflowed = true;
        }
    }

    fn set_chunking(&self, enabled: bool) {
        self.raw.set_chunking(enabled);
    }

    fn close(&self, code: u16, reason: String) {
        self.raw.send_close(code, reason);
    }
}

fn spawn_writer(
    mut sink: SplitSink<Socket, Message>,
    mut rx: mpsc::UnboundedReceiver<Out>,
    queued: Arc<AtomicUsize>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        while let Some(out) = rx.recv().await {
            match out {
                Out::Text(text) => {
                    let len = text.len();
                    let sent = sink.send(Message::text(text)).await;
                    queued.fetch_sub(len, Ordering::AcqRel);
                    if sent.is_err() {
                        return;
                    }
                }
                Out::Binary(bytes) => {
                    let len = bytes.len();
                    let sent = sink.send(Message::binary(bytes)).await;
                    queued.fetch_sub(len, Ordering::AcqRel);
                    if sent.is_err() {
                        return;
                    }
                }
                Out::Close(code, reason) => {
                    let frame = CloseFrame {
                        code: code.into(),
                        reason: reason.into(),
                    };
                    let _ = sink.send(Message::Close(Some(frame))).await;
                    let _ = sink.close().await;
                    return;
                }
            }
        }
    })
}

/// How a connection ends.
enum End {
    /// Send a close frame with this code and a static reason.
    Close((u16, &'static str)),
    /// Send a close frame with this code and an owned reason.
    CloseWith(u16, String),
    /// Drop the TCP connection without a close frame; the client sees 1006.
    Terminate(&'static str),
    /// The client closed or the transport failed.
    Gone,
}

const THROTTLED_CLOSE: (u16, &str) = (1013, "Too many password attempts");

pub async fn run(
    daemon: Arc<Daemon>,
    socket: Socket,
    peer: SocketAddr,
    shutdown: watch::Receiver<bool>,
    header: HeaderAuth,
) {
    let (sink, mut stream) = socket.split();
    let queued = Arc::new(AtomicUsize::new(0));
    let (tx, rx) = mpsc::unbounded_channel();
    let writer = spawn_writer(sink, rx, queued.clone());
    let mut out = Outbox {
        raw: RawSender::new(tx, queued),
        overflowed: false,
        waiting_status: false,
    };

    let timing = daemon.config.timing;
    // A wrong bearer token is closed before any hello (Paseo's
    // `attachAuthenticatedSocket`); a right one stands for the hello's
    // password.
    let hello = match header {
        HeaderAuth::Refused => {
            warn!(%peer, "refused a connection with a wrong password in its headers");
            Err(End::Close(close::INCORRECT_PASSWORD))
        }
        header => {
            await_hello(
                &daemon,
                &mut stream,
                &mut out,
                timing.hello_timeout,
                peer,
                header,
            )
            .await
        }
    };
    let end = match hello {
        Ok(hello) => {
            info!(%peer, client_id = hello.hello.client_id(), "client connected");
            let AdmittedHello { hello, admission } = hello;
            let shape = ClientShape {
                compact_provider_snapshots: hello.has(capability::COMPACT_PROVIDER_SNAPSHOTS),
                chunked_terminal_replay: hello.has(capability::TERMINAL_CHUNKED_REPLAY),
                owned_subscriptions: hello.has(capability::OWNED_SUBSCRIPTIONS),
                active_turn_behaviors: hello.has(capability::AGENT_ACTIVE_TURN_BEHAVIORS),
                provider_switches: hello.has(capability::TIMELINE_PROVIDER_SWITCHES),
                waiting_status: hello.has(capability::WORKSPACE_WAITING_STATUS),
            };
            out.waiting_status = shape.waiting_status;
            let session_id = hello.client_id().to_string();
            let client_type = client_type_name(hello.client_type);
            let proven_device = admission.device_key.as_ref().map(|key| ProvenDevice {
                public_key_b64: key.clone(),
                label: device_label(&hello, client_type),
                client_type: client_type.to_string(),
            });
            let view = ConnectionView {
                account_id: admission.account_id.clone(),
                credential_id: admission.credential_id.clone(),
                device_key: admission.device_key.clone(),
                auth_method: admission.auth_method,
                route: admission.route,
                session_id: Some(session_id.clone()),
            };
            let (registration, close_rx) = daemon.connections.register(view);
            let connection_id = registration.id();
            daemon.pause("access-after-register");
            if let Some(replaced) = &admission.replaced_credential_id {
                let closed = daemon
                    .connections
                    .close_credential(replaced, "Credential revoked");
                if closed > 0 {
                    info!(closed, credential_id = %replaced, "closed connections bound to a replaced credential");
                }
            }
            let caller = AccessCaller {
                connection_id,
                account_id: admission.account_id.clone(),
                permissions: OWNER_PERMISSIONS.to_vec(),
                credential_id: admission.credential_id.clone(),
                device_key: admission.device_key.clone(),
                proven_device,
                route: admission.route,
                auth_method: admission.auth_method,
                session_id: Some(session_id),
            };
            let end = if admission_is_live(&daemon, &admission) {
                out.send(&daemon.server_info_for(&admission).frame());
                out.set_chunking(hello.has(capability::BINARY_CHUNKING_V1));
                session(
                    &daemon,
                    &mut stream,
                    &mut out,
                    shape,
                    &caller,
                    shutdown,
                    close_rx,
                )
                .await
            } else {
                let reason = if daemon.access.status_for(&admission.account_id).is_err() {
                    "Account revoked"
                } else {
                    "Credential revoked"
                };
                End::CloseWith(4401, reason.to_string())
            };
            drop(registration);
            end
        }
        Err(end) => end,
    };
    match end {
        End::Close((code, reason)) => {
            debug!(%peer, code, reason, "closing");
            out.close(code, reason.to_string());
            drop(out);
            let _ = timeout(std::time::Duration::from_secs(2), writer).await;
        }
        End::CloseWith(code, reason) => {
            debug!(%peer, code, reason, "closing");
            out.close(code, reason);
            drop(out);
            let _ = timeout(std::time::Duration::from_secs(2), writer).await;
        }
        End::Terminate(why) => {
            warn!(%peer, why, "terminating socket");
            writer.abort();
        }
        End::Gone => {
            debug!(%peer, "client gone");
            drop(out);
            let _ = timeout(std::time::Duration::from_secs(2), writer).await;
        }
    }
}

struct AdmittedHello {
    hello: Hello,
    admission: Admission,
}

enum FrameRead {
    Text(String),
    Binary,
    Closed,
    Timeout,
    TooLarge,
}

fn is_message_too_long(err: &tokio_tungstenite::tungstenite::Error) -> bool {
    matches!(
        err,
        tokio_tungstenite::tungstenite::Error::Capacity(
            tokio_tungstenite::tungstenite::error::CapacityError::MessageTooLong { .. }
        )
    )
}

fn close_for_ws_read_error(err: &tokio_tungstenite::tungstenite::Error) -> End {
    if is_message_too_long(err) {
        End::Close(close::MESSAGE_TOO_BIG)
    } else {
        End::Gone
    }
}

async fn read_frame(stream: &mut SplitStream<Socket>, deadline: Instant) -> FrameRead {
    loop {
        let frame = tokio::select! {
            frame = stream.next() => frame,
            _ = sleep_until(deadline) => return FrameRead::Timeout,
        };
        match frame {
            None | Some(Ok(Message::Close(_))) => return FrameRead::Closed,
            Some(Err(err)) if is_message_too_long(&err) => return FrameRead::TooLarge,
            Some(Err(_)) => return FrameRead::Closed,
            Some(Ok(Message::Text(text))) => return FrameRead::Text(text.to_string()),
            Some(Ok(Message::Binary(_))) => return FrameRead::Binary,
            Some(Ok(_)) => continue, // control frames
        }
    }
}

fn close_for_reason(reason: RejectReason) -> (u16, &'static str) {
    match reason {
        RejectReason::IncompatibleProtocol => close::INCOMPATIBLE_PROTOCOL,
        RejectReason::PasswordRequired => close::PASSWORD_REQUIRED,
        RejectReason::IncorrectPassword => close::INCORRECT_PASSWORD,
        RejectReason::AuthRequired => (4401, "Authentication required"),
        RejectReason::InvalidCredential => (4401, "Invalid credential"),
        RejectReason::CredentialRevoked => (4401, "Device access revoked"),
        RejectReason::InvalidInvite => (4401, "Invalid invite"),
        RejectReason::InviteExpired => (4401, "Invite expired"),
        RejectReason::InviteUsed => (4401, "Invite already used"),
        RejectReason::AccountRevoked => (4401, "Account revoked"),
    }
}

fn reject_hello(
    out: &mut Outbox,
    daemon: &Daemon,
    reason: RejectReason,
    message: Option<&str>,
) -> End {
    let password_configured = daemon.config.password.is_some();
    out.send(&hello_rejected_with(
        reason,
        reason.accepts(password_configured),
        message,
        None,
    ));
    End::Close(close_for_reason(reason))
}

fn client_type_name(client_type: ClientType) -> &'static str {
    match client_type {
        ClientType::Mobile => "mobile",
        ClientType::Browser => "browser",
        ClientType::Cli => "cli",
        ClientType::Mcp => "mcp",
        ClientType::Hub => "hub",
    }
}

fn device_label(hello: &Hello, fallback: &str) -> String {
    let raw = hello
        .device
        .as_ref()
        .and_then(|device| device.label.as_deref())
        .unwrap_or(fallback);
    let cleaned: String = raw.trim().chars().filter(|c| !c.is_control()).collect();
    let cleaned = cleaned.trim();
    if cleaned.is_empty() {
        fallback.to_string()
    } else {
        cleaned.to_string()
    }
}

/// Waits for the first frame, which must be a valid hello, completes any
/// device challenge/proof handshake, and admits it.
async fn await_hello(
    daemon: &Daemon,
    stream: &mut SplitStream<Socket>,
    out: &mut Outbox,
    hello_timeout: std::time::Duration,
    peer: SocketAddr,
    header: HeaderAuth,
) -> Result<AdmittedHello, End> {
    let deadline = Instant::now() + hello_timeout;
    let hello = loop {
        match read_frame(stream, deadline).await {
            FrameRead::Text(text) => match parse_inbound(text.as_str()) {
                Ok(Inbound::Hello(hello)) => break *hello,
                Err(InboundError::UnknownFrame(kind)) if kind == HELLO_PROOF => {
                    return Err(reject_hello(
                        out,
                        daemon,
                        RejectReason::InvalidCredential,
                        Some("Device proof without a challenge"),
                    ));
                }
                Ok(_) | Err(InboundError::UnknownFrame(_)) => {
                    return Err(End::Close(close::MESSAGE_BEFORE_HELLO));
                }
                Err(_) => return Err(End::Close(close::INVALID_HELLO)),
            },
            FrameRead::Binary => return Err(End::Close(close::MESSAGE_BEFORE_HELLO)),
            FrameRead::Closed => return Err(End::Gone),
            FrameRead::Timeout => return Err(End::Close(close::HELLO_TIMEOUT)),
            FrameRead::TooLarge => return Err(End::Close(close::MESSAGE_TOO_BIG)),
        }
    };
    // An `auth` of another shape fails Paseo's hello schema.
    if !crate::auth::auth_well_formed(hello.auth.as_ref()) {
        return Err(End::Close(close::INVALID_HELLO));
    }
    if hello.protocol_version < 1 {
        return Err(reject_hello(
            out,
            daemon,
            RejectReason::IncompatibleProtocol,
            None,
        ));
    }
    if hello.client_id().is_empty() {
        return Err(End::Close(close::INVALID_HELLO));
    }
    if hello.has_reserved_client_id() {
        return Err(End::Close(close::INVALID_PLUGIN_CLIENT_ID));
    }

    let mut proven_device = None;
    if let Some(device) = &hello.device {
        if !hello.has(capability::DEVICE_AUTH) {
            return Err(reject_hello(
                out,
                daemon,
                RejectReason::InvalidCredential,
                Some("device_auth capability is required to sign in this device"),
            ));
        }
        if !is_valid_ed25519_public_key_b64(&device.public_key_b64) {
            return Err(reject_hello(
                out,
                daemon,
                RejectReason::InvalidCredential,
                Some("Invalid device public key"),
            ));
        }
        let nonce = match generate_nonce() {
            Ok(nonce) => nonce,
            Err(_) => return Err(End::CloseWith(1011, "Internal error".into())),
        };
        out.send(&hello_challenge(
            nonce.clone(),
            daemon.daemon_public_key_b64(),
            daemon.config.server_id.clone(),
        ));
        let proof_deadline = Instant::now() + hello_timeout;
        let proof_value = loop {
            match read_frame(stream, proof_deadline).await {
                FrameRead::Text(text) => {
                    let value: Option<serde_json::Value> = serde_json::from_str(&text).ok();
                    if let Some(value) = value
                        && value.get("type").and_then(serde_json::Value::as_str)
                            == Some(HELLO_PROOF)
                    {
                        break value;
                    }
                    return Err(reject_hello(
                        out,
                        daemon,
                        RejectReason::InvalidCredential,
                        Some("Invalid device proof"),
                    ));
                }
                FrameRead::Binary => {
                    return Err(reject_hello(
                        out,
                        daemon,
                        RejectReason::InvalidCredential,
                        Some("Invalid device proof"),
                    ));
                }
                FrameRead::Closed => return Err(End::Gone),
                FrameRead::Timeout => {
                    return Err(reject_hello(
                        out,
                        daemon,
                        RejectReason::InvalidCredential,
                        Some("Device challenge expired"),
                    ));
                }
                FrameRead::TooLarge => return Err(End::Close(close::MESSAGE_TOO_BIG)),
            }
        };
        let proof = match HelloProof::from_frame(proof_value) {
            Ok(proof) => proof,
            Err(_) => {
                return Err(reject_hello(
                    out,
                    daemon,
                    RejectReason::InvalidCredential,
                    Some("Invalid device proof"),
                ));
            }
        };
        if !verify_device_auth_challenge(
            &device.public_key_b64,
            &proof.signature_b64,
            &daemon.config.server_id,
            daemon.daemon_public_key_b64(),
            &nonce,
        ) {
            return Err(reject_hello(
                out,
                daemon,
                RejectReason::InvalidCredential,
                Some("Device signature verification failed"),
            ));
        }
        let client_type = client_type_name(hello.client_type);
        proven_device = Some(ProvenDevice {
            public_key_b64: device.public_key_b64.clone(),
            label: device_label(&hello, client_type),
            client_type: client_type.to_string(),
        });
    }

    let route = route_for(peer);
    let source_key = password_source_key(peer);
    match decide_admission(daemon, &hello, proven_device, header, route, &source_key).await {
        Ok(admission) => Ok(AdmittedHello { hello, admission }),
        Err(DecideError::Reject { reason, message }) => {
            let password_configured = daemon.config.password.is_some();
            out.send(&hello_rejected_with(
                reason,
                reason.accepts(password_configured),
                Some(&message),
                None,
            ));
            Err(End::Close(close_for_reason(reason)))
        }
        Err(DecideError::Throttled) => Err(End::Close(THROTTLED_CLOSE)),
        Err(DecideError::Internal(message)) => {
            warn!(%peer, %message, "admission failed internally");
            Err(End::CloseWith(1011, "Internal error".into()))
        }
    }
}

enum DecideError {
    Reject {
        reason: RejectReason,
        message: String,
    },
    Throttled,
    Internal(String),
}

impl DecideError {
    fn reject(reason: RejectReason, message: impl Into<String>) -> Self {
        Self::Reject {
            reason,
            message: message.into(),
        }
    }
}

fn owner_admission(
    daemon: &Daemon,
    route: AccessRoute,
    auth_method: AuthMethod,
    credential_id: Option<String>,
    device_key: Option<String>,
    replaced_credential_id: Option<String>,
) -> Admission {
    let summary = daemon.access.account_summary(OWNER_ACCOUNT_ID);
    let (account_label, avatar_revision) = match summary {
        Some(summary) => (summary.label, summary.avatar_revision),
        None => ("Owner".to_string(), None),
    };
    Admission {
        account_id: OWNER_ACCOUNT_ID.to_string(),
        account_label,
        avatar_revision,
        credential_id,
        device_key,
        auth_method,
        route,
        replaced_credential_id,
    }
}

fn access_error_to_decide(error: AccessError) -> DecideError {
    match error {
        AccessError::DeviceKeyConflict(_) | AccessError::InvalidCredential(_) => {
            DecideError::Reject {
                reason: RejectReason::InvalidCredential,
                message: error.message().to_string(),
            }
        }
        AccessError::InvalidInvite(_) => DecideError::Reject {
            reason: RejectReason::InvalidInvite,
            message: error.message().to_string(),
        },
        AccessError::InviteExpired(_) => DecideError::Reject {
            reason: RejectReason::InviteExpired,
            message: error.message().to_string(),
        },
        AccessError::InviteUsed(_) => DecideError::Reject {
            reason: RejectReason::InviteUsed,
            message: error.message().to_string(),
        },
        AccessError::AccountRevoked(_) => DecideError::Reject {
            reason: RejectReason::AccountRevoked,
            message: error.message().to_string(),
        },
        AccessError::NotSaved(message) => DecideError::Internal(message),
        other => DecideError::Reject {
            reason: RejectReason::InvalidCredential,
            message: other.message().to_string(),
        },
    }
}

async fn decide_admission(
    daemon: &Daemon,
    hello: &Hello,
    proven_device: Option<ProvenDevice>,
    header: HeaderAuth,
    route: AccessRoute,
    source_key: &str,
) -> Result<Admission, DecideError> {
    let now = SystemTime::now();
    let device_key = proven_device
        .as_ref()
        .map(|device| device.public_key_b64.clone());
    let auth_kind = hello.auth.as_ref().and_then(|auth| auth["kind"].as_str());

    // 1. An invitation wins over a saved credential and a password, and a
    // password sent alongside it is not looked at.
    if let Some(token) = hello.invite.as_deref() {
        let Some(device) = &proven_device else {
            return Err(DecideError::reject(
                RejectReason::InvalidInvite,
                "Device verification is required to redeem an invite",
            ));
        };
        let redemption = daemon
            .access
            .redeem_invitation(
                token,
                &device.public_key_b64,
                &device.label,
                &device.client_type,
                now,
            )
            .map_err(access_error_to_decide)?;
        daemon.notify_access_changed();
        return Ok(Admission {
            account_id: redemption.account.id,
            account_label: redemption.account.label,
            avatar_revision: redemption.account.avatar_revision,
            credential_id: Some(redemption.credential.id),
            device_key,
            auth_method: AuthMethod::Invite,
            route,
            replaced_credential_id: redemption.replaced.map(|replaced| replaced.credential_id),
        });
    }

    // 2. A live saved credential admits its account and beats a wrong
    // password.
    if let Some(device) = &proven_device {
        match daemon
            .access
            .admit_device_credential(&device.public_key_b64, now)
            .map_err(access_error_to_decide)?
        {
            SavedDeviceCredential::Live(found) => {
                return Ok(Admission {
                    account_id: found.account.id,
                    account_label: found.account.label,
                    avatar_revision: found.account.avatar_revision,
                    credential_id: Some(found.credential.id),
                    device_key,
                    auth_method: AuthMethod::Credential,
                    route,
                    replaced_credential_id: None,
                });
            }
            SavedDeviceCredential::CredentialRevoked => {
                return Err(DecideError::reject(
                    RejectReason::CredentialRevoked,
                    "Device signed out",
                ));
            }
            SavedDeviceCredential::AccountRevoked => {
                return Err(DecideError::reject(
                    RejectReason::AccountRevoked,
                    "Account is revoked",
                ));
            }
            SavedDeviceCredential::None => {}
        }
    }

    // 3. The host password (or the local credential).
    if daemon.config.password.is_some() {
        if auth_kind == Some("localCredential") {
            let token = hello
                .auth
                .as_ref()
                .and_then(|auth| auth["token"].as_str())
                .unwrap_or_default();
            if credential_matches(&daemon.local_credential, token) {
                daemon.password_limiter.reset(source_key);
                return Ok(owner_admission(
                    daemon,
                    route,
                    AuthMethod::LocalCredential,
                    None,
                    device_key,
                    None,
                ));
            }
            return Err(DecideError::reject(
                RejectReason::IncorrectPassword,
                "Incorrect password",
            ));
        }
        if matches!(header, HeaderAuth::Admitted) {
            daemon.password_limiter.reset(source_key);
            return Ok(owner_admission(
                daemon,
                route,
                AuthMethod::Password,
                None,
                device_key,
                None,
            ));
        }
        if auth_kind == Some("password") {
            let candidate = hello
                .auth
                .as_ref()
                .and_then(|auth| auth["password"].as_str())
                .unwrap_or_default();
            match daemon.verify_password(source_key, candidate).await {
                PasswordAttemptResult::Correct => {
                    let mut credential_id = None;
                    let mut replaced_credential_id = None;
                    if let Some(device) = &proven_device
                        && !hello.has(capability::KEEPS_HOST_PASSWORD)
                    {
                        let enrolled = daemon
                            .access
                            .enroll_password_device(
                                &device.public_key_b64,
                                &device.label,
                                &device.client_type,
                                true,
                                true,
                                now,
                            )
                            .map_err(access_error_to_decide)?;
                        daemon.notify_access_changed();
                        credential_id = Some(enrolled.credential.id);
                        replaced_credential_id =
                            enrolled.replaced.map(|replaced| replaced.credential_id);
                    }
                    return Ok(owner_admission(
                        daemon,
                        route,
                        AuthMethod::Password,
                        credential_id,
                        device_key,
                        replaced_credential_id,
                    ));
                }
                PasswordAttemptResult::Incorrect => {
                    return Err(DecideError::reject(
                        RejectReason::IncorrectPassword,
                        "Incorrect password",
                    ));
                }
                PasswordAttemptResult::Throttled => return Err(DecideError::Throttled),
            }
        }
        return Err(DecideError::reject(
            RejectReason::PasswordRequired,
            "Host password required",
        ));
    }

    // 4. Direct connections need an invite under protected mode; loopback is
    // local and never does.
    if route == AccessRoute::Direct && daemon.access.policy().mode == AccessMode::Protected {
        return Err(DecideError::reject(
            RejectReason::AuthRequired,
            "Invite required",
        ));
    }

    Ok(owner_admission(
        daemon,
        route,
        AuthMethod::Unprotected,
        None,
        device_key,
        None,
    ))
}

/// Whether the store still considers an admission's credential and account
/// live. Checked after registration so a revocation racing admission closes
/// the pending socket instead of leaving it live.
fn admission_is_live(daemon: &Daemon, admission: &Admission) -> bool {
    let now = SystemTime::now();
    match &admission.credential_id {
        Some(credential_id) => daemon.access.is_credential_active(credential_id, now),
        None => daemon.access.status_for(&admission.account_id).is_ok(),
    }
}

/// Forgets a connection's client ([`crate::push::Clients`]), and the Reef
/// routing over it, when dropped.
struct Gone<'a>(&'a Daemon, u64);

impl Drop for Gone<'_> {
    fn drop(&mut self) {
        self.0.clients.gone(self.1);
        self.0.router.gone(self.1);
        self.0.terminals.gone(self.1);
        self.0.diffs.gone(self.1);
    }
}

async fn session(
    daemon: &Arc<Daemon>,
    stream: &mut SplitStream<Socket>,
    out: &mut Outbox,
    shape: ClientShape,
    caller: &AccessCaller,
    mut shutdown: watch::Receiver<bool>,
    mut close_rx: mpsc::UnboundedReceiver<CloseSignal>,
) -> End {
    // Replies to requests that finish later (agent operations).
    let (late, mut late_replies) = mpsc::unbounded_channel();
    // Subscribe to changes before anything reads the store.
    let mut changes = daemon.changes();
    let generation = daemon.read(|store| store.generation.clone());
    let mut subs = Subscriptions::for_client(shape.compact_provider_snapshots);
    subs.provider_switches = shape.provider_switches;
    subs.frames = Some(Frames {
        raw: out.raw.clone(),
    });
    let mut transport = FrameTransport::new(out.raw.chunking());
    // However the session ends, notifications forget this client.
    let _gone = Gone(daemon, subs.connection());

    // Claimed by the first bare ping; renewed by every inbound frame after.
    let mut lease: Option<Instant> = None;
    let timing = daemon.config.timing;
    let mut lease_check = tokio::time::interval(timing.lease_check);
    lease_check.set_missed_tick_behavior(MissedTickBehavior::Delay);

    loop {
        if out.overflowed {
            return End::Terminate("outbound buffer over the high-water mark");
        }
        // Biased: store events published before a late reply was queued are
        // forwarded first, so a reply never overtakes the events it caused.
        tokio::select! {
            biased;
            frame = stream.next() => {
                let frame = match frame {
                    None | Some(Ok(Message::Close(_))) => return End::Gone,
                    Some(Err(err)) => return close_for_ws_read_error(&err),
                    Some(Ok(frame)) => frame,
                };
                let physical = match frame {
                    Message::Text(text) => TransportFrame::Text(text.to_string()),
                    Message::Binary(bytes) => TransportFrame::Binary(bytes.to_vec()),
                    // tungstenite answers protocol pings itself. They do not
                    // renew the lease, as in Paseo.
                    _ => continue,
                };
                if let Some(last) = lease.as_mut() {
                    *last = Instant::now();
                }
                let delivered = match transport.receive(physical) {
                    Ok(Some(frame)) => frame,
                    Ok(None) => continue,
                    Err(err) => {
                        debug!(%err, "invalid frame transport");
                        return End::Close(close::INVALID_FRAME_TRANSPORT);
                    }
                };
                match delivered {
                    TransportFrame::Text(text) => match parse_inbound(text.as_str()) {
                        Ok(Inbound::Session(message)) => {
                            for frame in
                                handlers::handle(daemon, &mut subs, shape, caller, &late, message)
                            {
                                out.send(&frame);
                            }
                        }
                        Ok(Inbound::Ping) => {
                            lease.get_or_insert_with(Instant::now);
                            out.send(&pong());
                        }
                        Ok(Inbound::Hello(_)) => return End::Close(close::UNEXPECTED_HELLO),
                        Ok(Inbound::RecordingState(_)) => {}
                        Err(err) => out.send(&status_error(&format!("Invalid message: {err}"))),
                    },
                    TransportFrame::Binary(bytes)
                        if matches!(bytes.first(), Some(0x02 | 0x03)) =>
                    {
                        // Terminal input (0x02) and resize (0x03), on a slot
                        // this socket holds.
                        daemon.terminals.binary(subs.connection(), &bytes);
                    }
                    TransportFrame::Binary(bytes)
                        if matches!(
                            bytes.first().copied(),
                            Some(
                                file_transfer::OPCODE_FILE_BEGIN
                                    | file_transfer::OPCODE_FILE_CHUNK
                                    | file_transfer::OPCODE_FILE_END
                            )
                        ) =>
                    {
                        // Malformed file-transfer frames decode to None and
                        // are dropped, not turned into a protocol close or a
                        // binary error frame.
                        match file_transfer::decode_file_transfer_frame(&bytes) {
                            Some(frame) => {
                                let request_id = frame.request_id().to_string();
                                let opcode = frame.opcode();
                                match subs.uploads.receive_frame(frame) {
                                    Some(response) => out.send(&response),
                                    None => debug!(
                                        request_id,
                                        opcode,
                                        "file transfer frame ignored or buffered"
                                    ),
                                }
                            }
                            None => debug!("malformed file transfer frame dropped"),
                        }
                    }
                    TransportFrame::Binary(_) => {
                        out.send(&status_error("Invalid message: unknown binary frame"));
                    }
                }
            }
            change = changes.recv() => match change {
                Ok(event) => {
                    for frame in subs.route(&event, &generation) {
                        out.send(&frame);
                    }
                }
                Err(broadcast::error::RecvError::Lagged(_)) => {
                    // The client resynchronizes from its cursors on reconnect.
                    return End::Terminate("fell behind the change feed");
                }
                Err(broadcast::error::RecvError::Closed) => return End::Close(close::SHUTTING_DOWN),
            },
            Some(reply) = late_replies.recv() => out.send(&reply),
            Some(signal) = close_rx.recv() => return End::CloseWith(signal.code, signal.reason),
            _ = lease_check.tick() => {
                if lease.is_some_and(|last| last.elapsed() > timing.lease) {
                    return End::Terminate("socket lease expired");
                }
            }
            _ = shutdown.changed() => return End::Close(close::SHUTTING_DOWN),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{End, close_for_ws_read_error, waiting_as_running};
    use serde_json::json;
    use tokio_tungstenite::tungstenite::Error;
    use tokio_tungstenite::tungstenite::error::CapacityError;

    #[test]
    fn oversized_websocket_messages_map_to_1009() {
        let oversized = Error::Capacity(CapacityError::MessageTooLong {
            size: 1,
            max_size: 0,
        });
        match close_for_ws_read_error(&oversized) {
            End::Close(close) => assert_eq!(close, (1009, "Max payload size exceeded")),
            other => panic!("unexpected end: {}", matches!(other, End::Gone)),
        }
        assert!(matches!(
            close_for_ws_read_error(&Error::Capacity(CapacityError::TooManyHeaders)),
            End::Gone
        ));
    }

    #[test]
    fn a_waiting_workspace_is_running_to_a_client_that_does_not_know_waiting() {
        let frame = |payload| json!({"type": "session", "message": {"type": "fetch_workspaces_response", "payload": payload}});
        let list = waiting_as_running(&frame(json!({"entries": [
            {"id": "w1", "status": "waiting"}, {"id": "w2", "status": "done"}]})))
        .expect("changed");
        let entries = &list["message"]["payload"]["entries"];
        assert_eq!(entries[0]["status"], "running");
        assert_eq!(entries[1]["status"], "done");
        let push = json!({"type": "session", "message": {"type": "workspace_update",
            "payload": {"kind": "upsert", "workspace": {"id": "w1", "status": "waiting"}}}});
        let push = waiting_as_running(&push).expect("changed");
        assert_eq!(push["message"]["payload"]["workspace"]["status"], "running");
        assert!(waiting_as_running(&frame(json!({"entries": [{"status": "done"}]}))).is_none());
        let opened = json!({"type": "session", "message": {"type": "open_project_response",
            "payload": {"workspace": {"id": "w1", "status": "waiting"}, "error": null}}});
        let opened = waiting_as_running(&opened).expect("changed");
        assert_eq!(
            opened["message"]["payload"]["workspace"]["status"],
            "running"
        );
    }
}
