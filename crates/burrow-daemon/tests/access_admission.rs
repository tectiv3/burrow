//! Admission, device challenge/proof, password/enrollment, invites, server_info
//! access fields and the live connection registry.

use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use burrow_daemon::access_store::{AccessRoute, OWNER_ACCOUNT_ID, OWNER_PERMISSIONS, PolicyCaller};
use burrow_daemon::auth::{AuthMethod, Password};
use burrow_daemon::device_auth::DeviceKeypair;
use burrow_daemon::{Config, Daemon, Running, seed, start};
use burrow_protocol::access::{AccessMode, InvitationTargetKind};
use burrow_protocol::envelope::hello_proof;
use burrow_protocol::hello::capability;
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::net::TcpStream;
use tokio::time::{sleep, timeout};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::{HeaderValue, Response};
use tokio_tungstenite::tungstenite::{Error, Message};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

type Ws = WebSocketStream<MaybeTlsStream<TcpStream>>;
const WAIT: Duration = Duration::from_secs(5);

struct Home(PathBuf);

impl Home {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "burrow-access-admission-{name}-{}",
            uuid::Uuid::new_v4().simple()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn config(&self) -> Config {
        let mut config = Config::ephemeral();
        config.home = Some(self.0.clone());
        config
    }
}

impl Drop for Home {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn open_daemon(home: &Home, password: Option<&str>) -> Arc<Daemon> {
    let mut config = home.config();
    config.password = password.and_then(Password::new);
    Daemon::open(config).expect("open daemon")
}

fn protect(daemon: &Daemon) {
    daemon
        .access
        .set_policy(
            &PolicyCaller {
                account_id: OWNER_ACCOUNT_ID.into(),
                permissions: OWNER_PERMISSIONS.to_vec(),
                route: AccessRoute::Local,
                password_configured: daemon.config.password.is_some(),
                proven_device: None,
            },
            Some(AccessMode::Protected),
            None,
            SystemTime::now(),
        )
        .expect("enable protected mode");
}

async fn running(home: &Home, password: Option<&str>) -> Running {
    let daemon = open_daemon(home, password);
    seed::demo(&daemon);
    start(daemon).await.expect("start")
}

fn base_hello() -> Value {
    json!({
        "type": "hello",
        "clientId": "cid_access_admission",
        "clientType": "cli",
        "protocolVersion": 1,
        "appVersion": "access-admission-test",
        "capabilities": {},
    })
}

async fn connect(running: &Running) -> Ws {
    let url = running.url();
    let (ws, _) = connect_async(url.as_str()).await.expect("upgrade");
    ws
}

async fn connect_url(url: &str) -> Ws {
    let (ws, _) = connect_async(url).await.expect("upgrade");
    ws
}

async fn upgrade(
    running: &Running,
    headers: &[(&'static str, &str)],
) -> Result<(Ws, Response<Option<Vec<u8>>>), Error> {
    let mut request = running.url().into_client_request().expect("request");
    for (name, value) in headers {
        request
            .headers_mut()
            .insert(*name, HeaderValue::from_str(value).expect("header"));
    }
    connect_async(request).await
}

async fn send(ws: &mut Ws, frame: &Value) {
    ws.send(Message::text(frame.to_string()))
        .await
        .expect("send");
}

async fn next_message(ws: &mut Ws) -> Message {
    timeout(WAIT, ws.next())
        .await
        .expect("frame in time")
        .expect("open")
        .expect("ok")
}

async fn next_json(ws: &mut Ws) -> Value {
    loop {
        match next_message(ws).await {
            Message::Text(text) => {
                return serde_json::from_str(text.as_str()).expect("json frame");
            }
            Message::Close(frame) => panic!("unexpected close: {frame:?}"),
            _ => {}
        }
    }
}

/// Sends `hello`, answering a device challenge for `device` when one arrives,
/// and collects frames until `server_info` or close.
async fn admit(
    ws: &mut Ws,
    hello: Value,
    device: Option<&DeviceKeypair>,
) -> (Vec<Value>, Option<(u16, String)>) {
    send(ws, &hello).await;
    let mut frames = Vec::new();
    let mut awaiting_proof = device.is_some();
    loop {
        match timeout(WAIT, ws.next()).await.expect("answer in time") {
            Some(Ok(Message::Text(text))) => {
                let frame: Value = serde_json::from_str(text.as_str()).expect("json");
                if awaiting_proof && frame["type"] == "hello.challenge" {
                    let dev = device.expect("device");
                    let signature = dev.sign_challenge(
                        frame["serverId"].as_str().expect("serverId"),
                        frame["daemonPublicKeyB64"]
                            .as_str()
                            .expect("daemonPublicKeyB64"),
                        frame["nonce"].as_str().expect("nonce"),
                    );
                    send(ws, &hello_proof(signature)).await;
                    awaiting_proof = false;
                    frames.push(frame);
                    continue;
                }
                let info = frame["message"]["payload"]["status"] == "server_info";
                frames.push(frame);
                if info {
                    return (frames, None);
                }
            }
            Some(Ok(Message::Close(Some(close)))) => {
                return (frames, Some((close.code.into(), close.reason.to_string())));
            }
            Some(Ok(Message::Close(None))) | None | Some(Err(_)) => {
                return (frames, None);
            }
            Some(Ok(_)) => {}
        }
    }
}

fn server_info_payload(frames: &[Value]) -> Value {
    frames
        .iter()
        .find(|frame| frame["message"]["payload"]["status"] == "server_info")
        .expect("server_info frame")["message"]["payload"]
        .clone()
}

fn rejection(frames: &[Value]) -> &Value {
    frames
        .iter()
        .find(|frame| frame["type"] == "hello.rejected")
        .expect("hello.rejected frame")
}

async fn close_of(ws: &mut Ws) -> (u16, String) {
    loop {
        match next_message(ws).await {
            Message::Close(Some(close)) => return (close.code.into(), close.reason.to_string()),
            Message::Close(None) => panic!("no close code"),
            _ => {}
        }
    }
}

fn create_invite(
    running: &Running,
    target_kind: InvitationTargetKind,
    target_account_id: Option<&str>,
    target_label: Option<&str>,
    expires_in_ms: Option<u64>,
) -> burrow_protocol::access::InvitationCreated {
    let now = SystemTime::now();
    running
        .daemon
        .access
        .create_invitation(
            OWNER_ACCOUNT_ID,
            &OWNER_PERMISSIONS,
            target_kind,
            target_account_id,
            target_label,
            (target_kind == InvitationTargetKind::NewAccount).then_some(&OWNER_PERMISSIONS[..]),
            expires_in_ms,
            now,
        )
        .expect("invite created")
}

fn device_hello(
    device: &DeviceKeypair,
    caps: &[&str],
    auth: Option<Value>,
    invite: Option<&str>,
) -> Value {
    let mut hello = base_hello();
    let mut capabilities = serde_json::Map::new();
    for cap in caps {
        capabilities.insert((*cap).to_string(), Value::Bool(true));
    }
    hello["capabilities"] = Value::Object(capabilities);
    if let Some(auth) = auth {
        hello["auth"] = auth;
    }
    if let Some(invite) = invite {
        hello["invite"] = Value::String(invite.to_string());
    }
    hello["device"] = json!({
        "alg": "ed25519",
        "publicKeyB64": device.public_key_b64(),
        "label": "Access Test Device",
    });
    hello
}

#[tokio::test]
async fn startup_creates_access_state_and_stable_daemon_keypair_and_fails_on_corrupt_state() {
    let home = Home::new("startup");
    let daemon = open_daemon(&home, None);
    let key = daemon.daemon_public_key_b64().to_string();
    assert!(home.0.join("access").join("state.json").is_file());
    assert!(home.0.join("daemon-keypair.json").is_file());
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(home.0.join("daemon-keypair.json"))
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600);
    }
    drop(daemon);

    let again = open_daemon(&home, None);
    assert_eq!(again.daemon_public_key_b64(), key);
    drop(again);

    let corrupt = home.0.join("access").join("state.json");
    std::fs::write(&corrupt, "{not valid json").unwrap();
    let mut config = home.config();
    config.password = None;
    let error = match Daemon::open(config) {
        Ok(_) => panic!("corrupt access state must fail startup"),
        Err(error) => error,
    };
    assert!(
        error.to_string().contains("corrupt") || error.to_string().contains("expected"),
        "{error}"
    );
    assert_eq!(
        std::fs::read_to_string(&corrupt).unwrap(),
        "{not valid json"
    );
}

#[tokio::test]
async fn open_admission_emits_full_server_info_and_registers_the_connection() {
    let home = Home::new("open-info");
    let running = running(&home, None).await;
    let mut ws = connect(&running).await;
    let hello = {
        let mut hello = base_hello();
        hello["capabilities"] = json!({"hello_rejection": true});
        hello
    };
    let (frames, close) = admit(&mut ws, hello, None).await;
    assert_eq!(close, None);
    assert_eq!(frames.len(), 1);
    let info = server_info_payload(&frames);
    assert_eq!(info["status"], "server_info");
    assert_eq!(info["passwordConfigured"], false);
    assert_eq!(info["passwordManagedByEnv"], false);
    assert_eq!(info["localCredentialAuth"], false);
    assert_eq!(
        info["currentAccount"],
        json!({"id": "owner", "label": "Owner", "avatarRevision": null})
    );
    assert_eq!(info["currentCredentialId"], Value::Null);
    assert_eq!(info["features"]["daemonAccounts"], true);
    assert_eq!(info["features"]["independentHostPassword"], true);

    let snapshot = running.daemon.connections.snapshot();
    assert_eq!(snapshot.len(), 1);
    let (_, view) = &snapshot[0];
    assert_eq!(view.account_id, "owner");
    assert_eq!(view.auth_method, AuthMethod::Unprotected);
    assert_eq!(view.route, AccessRoute::Local);
    assert_eq!(view.credential_id, None);
    assert_eq!(view.device_key, None);
}

#[tokio::test]
async fn local_credential_auth_admits_owner_and_marks_server_info() {
    let home = Home::new("local-credential");
    let running = running(&home, Some("hunter2")).await;
    let local = running.daemon.local_credential.clone();
    let mut ws = connect(&running).await;
    let hello = {
        let mut hello = base_hello();
        hello["capabilities"] = json!({});
        hello["auth"] = json!({"kind": "localCredential", "token": local});
        hello
    };
    let (frames, close) = admit(&mut ws, hello, None).await;
    assert_eq!(close, None);
    let info = server_info_payload(&frames);
    assert_eq!(info["localCredentialAuth"], true);
    assert_eq!(info["passwordConfigured"], true);
    assert_eq!(info["currentAccount"]["id"], "owner");
    assert_eq!(info["currentCredentialId"], Value::Null);
    let snapshot = running.daemon.connections.snapshot();
    assert_eq!(
        snapshot.last().unwrap().1.auth_method,
        AuthMethod::LocalCredential
    );

    let mut ws = connect(&running).await;
    let mut bad = base_hello();
    bad["auth"] = json!({"kind": "localCredential", "token": "not-the-credential"});
    let (frames, close) = admit(&mut ws, bad, None).await;
    assert_eq!(rejection(&frames)["reason"], "incorrect_password");
    assert_eq!(rejection(&frames)["accepts"], json!(["password"]));
    assert_eq!(
        rejection(&frames)["message"],
        Value::String("Incorrect password".into())
    );
    assert_eq!(close, Some((4401, "Incorrect password".into())));
}

#[tokio::test]
async fn password_required_wrong_and_correct_in_protected_mode() {
    let home = Home::new("password-flow");
    let daemon = open_daemon(&home, Some("hunter2"));
    protect(&daemon);
    seed::demo(&daemon);
    let running = start(daemon).await.expect("start");

    let mut ws = connect(&running).await;
    let (frames, close) = admit(&mut ws, base_hello(), None).await;
    assert_eq!(rejection(&frames)["reason"], "password_required");
    assert_eq!(rejection(&frames)["accepts"], json!(["password"]));
    assert_eq!(rejection(&frames)["message"], "Host password required");
    assert_eq!(close, Some((4401, "Password required".into())));

    let mut ws = connect(&running).await;
    let mut wrong = base_hello();
    wrong["auth"] = json!({"kind": "password", "password": "wrong"});
    let (frames, close) = admit(&mut ws, wrong, None).await;
    assert_eq!(rejection(&frames)["reason"], "incorrect_password");
    assert_eq!(rejection(&frames)["message"], "Incorrect password");
    assert_eq!(close, Some((4401, "Incorrect password".into())));

    let mut ws = connect(&running).await;
    let mut right = base_hello();
    right["auth"] = json!({"kind": "password", "password": "hunter2"});
    let (frames, close) = admit(&mut ws, right, None).await;
    assert_eq!(close, None);
    let info = server_info_payload(&frames);
    assert_eq!(info["currentAccount"]["id"], "owner");
    assert_eq!(info["currentCredentialId"], Value::Null);
    assert_eq!(info["localCredentialAuth"], false);
    assert_eq!(info["passwordConfigured"], true);
    let snapshot = running.daemon.connections.snapshot();
    assert_eq!(snapshot.last().unwrap().1.auth_method, AuthMethod::Password);
}

#[tokio::test]
async fn challenge_proof_happy_path_and_malformed_cases() {
    let home = Home::new("challenge");
    let running = running(&home, None).await;
    let device = DeviceKeypair::generate().unwrap();

    let mut ws = connect(&running).await;
    let hello = device_hello(&device, &[capability::DEVICE_AUTH], None, None);
    let (frames, close) = admit(&mut ws, hello, Some(&device)).await;
    assert_eq!(close, None);
    let challenge = frames
        .iter()
        .find(|frame| frame["type"] == "hello.challenge")
        .expect("challenge frame");
    assert_eq!(
        challenge["daemonPublicKeyB64"],
        running.daemon.daemon_public_key_b64()
    );
    assert_eq!(
        challenge["serverId"],
        running.daemon.config.server_id.as_str()
    );
    let nonce = challenge["nonce"].as_str().unwrap();
    assert!(
        burrow_daemon::device_auth::decode_canonical_base64(nonce, 32).is_some(),
        "32-byte canonical nonce"
    );
    let info = server_info_payload(&frames);
    assert_eq!(info["currentAccount"]["id"], "owner");
    assert_eq!(info["currentCredentialId"], Value::Null);

    // Malformed key: rejection before a challenge.
    let bad_key_device = DeviceKeypair::generate().unwrap();
    let mut bad_key = device_hello(&bad_key_device, &[capability::DEVICE_AUTH], None, None);
    bad_key["device"]["publicKeyB64"] = json!("not-a-key");
    let mut ws = connect(&running).await;
    let (frames, close) = admit(&mut ws, bad_key, None).await;
    assert_eq!(rejection(&frames)["reason"], "invalid_credential");
    assert_eq!(
        rejection(&frames)["accepts"],
        json!(["device_auth", "invite"])
    );
    assert_eq!(rejection(&frames)["message"], "Invalid device public key");
    assert_eq!(close, Some((4401, "Invalid credential".into())));

    // Missing device_auth capability.
    let mut ws = connect(&running).await;
    let missing_cap = device_hello(&device, &[], None, None);
    let (frames, close) = admit(&mut ws, missing_cap, None).await;
    assert_eq!(rejection(&frames)["reason"], "invalid_credential");
    assert_eq!(
        rejection(&frames)["message"],
        "device_auth capability is required to sign in this device"
    );
    assert_eq!(close, Some((4401, "Invalid credential".into())));

    // Wrong signature after a real challenge.
    let mut ws = connect(&running).await;
    let hello = device_hello(&device, &[capability::DEVICE_AUTH], None, None);
    send(&mut ws, &hello).await;
    let challenge = next_json(&mut ws).await;
    assert_eq!(challenge["type"], "hello.challenge");
    let other = DeviceKeypair::generate().unwrap();
    let wrong = other.sign_challenge(
        challenge["serverId"].as_str().unwrap(),
        challenge["daemonPublicKeyB64"].as_str().unwrap(),
        challenge["nonce"].as_str().unwrap(),
    );
    send(&mut ws, &hello_proof(wrong)).await;
    let rejected = next_json(&mut ws).await;
    assert_eq!(rejected["type"], "hello.rejected");
    assert_eq!(rejected["reason"], "invalid_credential");
    assert_eq!(rejected["message"], "Device signature verification failed");
    assert_eq!(close_of(&mut ws).await, (4401, "Invalid credential".into()));

    // Malformed proof frame during the challenge.
    let mut ws = connect(&running).await;
    let hello = device_hello(&device, &[capability::DEVICE_AUTH], None, None);
    send(&mut ws, &hello).await;
    let _ = next_json(&mut ws).await;
    send(
        &mut ws,
        &json!({"type": "hello.proof", "alg": "x25519", "signatureB64": "x"}),
    )
    .await;
    let rejected = next_json(&mut ws).await;
    assert_eq!(rejected["reason"], "invalid_credential");
    assert_eq!(rejected["message"], "Invalid device proof");
    assert_eq!(close_of(&mut ws).await, (4401, "Invalid credential".into()));

    // Any other frame during the challenge is invalid_credential.
    let mut ws = connect(&running).await;
    let hello = device_hello(&device, &[capability::DEVICE_AUTH], None, None);
    send(&mut ws, &hello).await;
    let _ = next_json(&mut ws).await;
    send(&mut ws, &json!({"type": "ping"})).await;
    let rejected = next_json(&mut ws).await;
    assert_eq!(rejected["reason"], "invalid_credential");
    assert_eq!(rejected["message"], "Invalid device proof");
    assert_eq!(close_of(&mut ws).await, (4401, "Invalid credential".into()));

    // Proof without a challenge.
    let mut ws = connect(&running).await;
    send(&mut ws, &hello_proof("AAAA")).await;
    let rejected = next_json(&mut ws).await;
    assert_eq!(rejected["reason"], "invalid_credential");
    assert_eq!(rejected["message"], "Device proof without a challenge");
    assert_eq!(close_of(&mut ws).await, (4401, "Invalid credential".into()));

    // Challenge timeout rejects as invalid_credential.
    let timeout_home = Home::new("challenge-timeout");
    let mut config = timeout_home.config();
    config.timing.hello_timeout = Duration::from_millis(250);
    let running_timeout = start(Daemon::open(config).unwrap()).await.unwrap();
    let mut ws = connect(&running_timeout).await;
    let hello = device_hello(&device, &[capability::DEVICE_AUTH], None, None);
    send(&mut ws, &hello).await;
    let challenge = next_json(&mut ws).await;
    assert_eq!(challenge["type"], "hello.challenge");
    let rejected = next_json(&mut ws).await;
    assert_eq!(rejected["reason"], "invalid_credential");
    assert_eq!(rejected["message"], "Device challenge expired");
    assert_eq!(close_of(&mut ws).await, (4401, "Invalid credential".into()));
    running_timeout.shutdown().await;
}

#[tokio::test]
async fn invite_new_account_and_existing_account_flows() {
    let home = Home::new("invites");
    let running = running(&home, None).await;
    let alice = create_invite(
        &running,
        InvitationTargetKind::NewAccount,
        None,
        Some("Alice"),
        None,
    );
    let device_a = DeviceKeypair::generate().unwrap();
    let mut ws = connect(&running).await;
    let hello = device_hello(
        &device_a,
        &[capability::DEVICE_AUTH],
        None,
        Some(&alice.token),
    );
    let (frames, close) = admit(&mut ws, hello, Some(&device_a)).await;
    assert_eq!(close, None);
    let info = server_info_payload(&frames);
    let account_id = info["currentAccount"]["id"].as_str().unwrap().to_string();
    assert!(account_id.starts_with("acc_"), "{account_id}");
    assert_eq!(info["currentAccount"]["label"], "Alice");
    assert_eq!(info["currentAccount"]["avatarRevision"], Value::Null);
    let first_credential = info["currentCredentialId"]
        .as_str()
        .expect("credential id")
        .to_string();
    assert!(first_credential.starts_with("cred_"));
    let entry = running
        .daemon
        .access
        .account_entry(&account_id, SystemTime::now())
        .expect("account entry");
    assert_eq!(entry.label, "Alice");
    assert_eq!(entry.credentials.unwrap().len(), 1);
    assert!(
        running
            .daemon
            .access
            .invitations(SystemTime::now())
            .is_empty()
    );
    let snapshot = running.daemon.connections.snapshot();
    let view = &snapshot.last().unwrap().1;
    assert_eq!(view.auth_method, AuthMethod::Invite);
    assert_eq!(view.account_id, account_id);
    assert_eq!(
        view.credential_id.as_deref(),
        Some(first_credential.as_str())
    );

    // Reusing the token is invite_used.
    let device_b = DeviceKeypair::generate().unwrap();
    let mut ws = connect(&running).await;
    let reused = device_hello(
        &device_b,
        &[capability::DEVICE_AUTH],
        None,
        Some(&alice.token),
    );
    let (frames, close) = admit(&mut ws, reused, Some(&device_b)).await;
    assert_eq!(rejection(&frames)["reason"], "invite_used");
    assert_eq!(rejection(&frames)["accepts"], json!(["invite"]));
    assert_eq!(close, Some((4401, "Invite already used".into())));

    // Unknown token, invite without device proof, and expired invite.
    let mut ws = connect(&running).await;
    let unknown = device_hello(
        &device_b,
        &[capability::DEVICE_AUTH],
        None,
        Some("paseo_inv_unknown"),
    );
    let (frames, _) = admit(&mut ws, unknown, Some(&device_b)).await;
    assert_eq!(rejection(&frames)["reason"], "invalid_invite");
    assert_eq!(rejection(&frames)["message"], "Invite is invalid");

    let mut ws = connect(&running).await;
    let mut no_device = base_hello();
    no_device["invite"] = json!("paseo_inv_anything");
    let (frames, close) = admit(&mut ws, no_device, None).await;
    assert_eq!(rejection(&frames)["reason"], "invalid_invite");
    assert_eq!(
        rejection(&frames)["message"],
        "Device verification is required to redeem an invite"
    );
    assert_eq!(close, Some((4401, "Invalid invite".into())));

    let expiring = create_invite(
        &running,
        InvitationTargetKind::NewAccount,
        None,
        Some("Expired"),
        Some(1),
    );
    sleep(Duration::from_millis(10)).await;
    let mut ws = connect(&running).await;
    let expired = device_hello(
        &device_b,
        &[capability::DEVICE_AUTH],
        None,
        Some(&expiring.token),
    );
    let (frames, close) = admit(&mut ws, expired, Some(&device_b)).await;
    assert_eq!(rejection(&frames)["reason"], "invite_expired");
    assert_eq!(close, Some((4401, "Invite expired".into())));

    // Existing account invite adds a credential to the same account.
    let existing = create_invite(
        &running,
        InvitationTargetKind::ExistingAccount,
        Some(&account_id),
        None,
        None,
    );
    let device_c = DeviceKeypair::generate().unwrap();
    let mut ws = connect(&running).await;
    let hello = device_hello(
        &device_c,
        &[capability::DEVICE_AUTH],
        None,
        Some(&existing.token),
    );
    let (frames, close) = admit(&mut ws, hello, Some(&device_c)).await;
    assert_eq!(close, None);
    let info = server_info_payload(&frames);
    assert_eq!(info["currentAccount"]["id"], account_id.as_str());
    assert_eq!(info["currentAccount"]["label"], "Alice");
    let second_credential = info["currentCredentialId"]
        .as_str()
        .expect("second credential");
    assert_ne!(second_credential, first_credential);
    let entry = running
        .daemon
        .access
        .account_entry(&account_id, SystemTime::now())
        .unwrap();
    assert_eq!(entry.credentials.unwrap().len(), 2);
}

#[tokio::test]
async fn saved_credential_reconnect_and_password_enrollment_variants() {
    let home = Home::new("enrollment");
    let running = running(&home, Some("hunter2")).await;
    let device = DeviceKeypair::generate().unwrap();

    // Password + proven device without keeps_host_password enrolls a credential.
    let mut ws = connect(&running).await;
    let hello = device_hello(
        &device,
        &[capability::DEVICE_AUTH],
        Some(json!({"kind": "password", "password": "hunter2"})),
        None,
    );
    let (frames, close) = admit(&mut ws, hello, Some(&device)).await;
    assert_eq!(close, None);
    let info = server_info_payload(&frames);
    let credential_id = info["currentCredentialId"]
        .as_str()
        .expect("enrolled credential")
        .to_string();
    assert!(info["currentAccount"]["id"] == "owner");

    // Reconnecting with the saved credential needs no password.
    let mut ws = connect(&running).await;
    let hello = device_hello(&device, &[capability::DEVICE_AUTH], None, None);
    let (frames, close) = admit(&mut ws, hello, Some(&device)).await;
    assert_eq!(close, None);
    let info = server_info_payload(&frames);
    assert_eq!(
        info["currentCredentialId"].as_str(),
        Some(credential_id.as_str())
    );
    assert_eq!(
        running
            .daemon
            .connections
            .snapshot()
            .last()
            .unwrap()
            .1
            .auth_method,
        AuthMethod::Credential
    );

    // The saved credential wins over a wrong password sent alongside it.
    let mut ws = connect(&running).await;
    let hello = device_hello(
        &device,
        &[capability::DEVICE_AUTH],
        Some(json!({"kind": "password", "password": "wrong"})),
        None,
    );
    let (frames, close) = admit(&mut ws, hello, Some(&device)).await;
    assert_eq!(close, None);
    assert_eq!(
        server_info_payload(&frames)["currentCredentialId"].as_str(),
        Some(credential_id.as_str())
    );

    // keeps_host_password suppresses enrollment.
    let kept = DeviceKeypair::generate().unwrap();
    let mut ws = connect(&running).await;
    let hello = device_hello(
        &kept,
        &[capability::DEVICE_AUTH, capability::KEEPS_HOST_PASSWORD],
        Some(json!({"kind": "password", "password": "hunter2"})),
        None,
    );
    let (frames, close) = admit(&mut ws, hello, Some(&kept)).await;
    assert_eq!(close, None);
    let info = server_info_payload(&frames);
    assert_eq!(info["currentCredentialId"], Value::Null);
    assert!(
        running
            .daemon
            .access
            .credential_for_device(kept.public_key_b64(), SystemTime::now())
            .is_none()
    );
    let mut ws = connect(&running).await;
    let hello = device_hello(&kept, &[capability::DEVICE_AUTH], None, None);
    let (frames, close) = admit(&mut ws, hello, Some(&kept)).await;
    assert_eq!(rejection(&frames)["reason"], "password_required");
    assert_eq!(close, Some((4401, "Password required".into())));

    // Upgrade bearer acts as the correct password with no enrollment.
    let bearer_device = DeviceKeypair::generate().unwrap();
    let (mut ws, response) = upgrade(&running, &[("authorization", "Bearer hunter2")])
        .await
        .expect("upgraded");
    assert_eq!(response.status().as_u16(), 101);
    let hello = device_hello(&bearer_device, &[capability::DEVICE_AUTH], None, None);
    let (frames, close) = admit(&mut ws, hello, Some(&bearer_device)).await;
    assert_eq!(close, None);
    let info = server_info_payload(&frames);
    assert_eq!(info["currentAccount"]["id"], "owner");
    assert_eq!(info["currentCredentialId"], Value::Null);
    assert!(
        running
            .daemon
            .access
            .credential_for_device(bearer_device.public_key_b64(), SystemTime::now())
            .is_none()
    );
}

#[tokio::test]
async fn upgrade_bearer_with_invite_still_takes_the_invite_path() {
    let home = Home::new("bearer-invite");
    let running = running(&home, Some("hunter2")).await;
    let invite = create_invite(
        &running,
        InvitationTargetKind::NewAccount,
        None,
        Some("Invited"),
        None,
    );
    let device = DeviceKeypair::generate().unwrap();
    let (mut ws, _) = upgrade(&running, &[("authorization", "Bearer hunter2")])
        .await
        .expect("upgraded");
    let hello = device_hello(
        &device,
        &[capability::DEVICE_AUTH],
        Some(json!({"kind": "password", "password": "wrong"})),
        Some(&invite.token),
    );
    let (frames, close) = admit(&mut ws, hello, Some(&device)).await;
    assert_eq!(close, None);
    let info = server_info_payload(&frames);
    assert_eq!(info["currentAccount"]["label"], "Invited");
    assert!(info["currentCredentialId"].is_string());
    assert_ne!(info["currentAccount"]["id"], "owner");
}

#[tokio::test]
async fn password_enrollment_replacing_a_live_credential_closes_the_old_socket() {
    let home = Home::new("replace-live");
    let running = running(&home, Some("hunter2")).await;
    let invite = create_invite(
        &running,
        InvitationTargetKind::NewAccount,
        None,
        Some("Alice"),
        None,
    );
    let device = DeviceKeypair::generate().unwrap();

    // Put this source into the 500 ms password backoff so the password
    // sign-in pauses while an invite redeems the same device key for Alice.
    for _ in 0..4 {
        let mut ws = connect(&running).await;
        let mut hello = base_hello();
        hello["auth"] = json!({"kind": "password", "password": "wrong"});
        let (frames, close) = admit(&mut ws, hello, None).await;
        assert_eq!(rejection(&frames)["reason"], "incorrect_password");
        assert_eq!(close, Some((4401, "Incorrect password".into())));
    }

    let url = running.url();
    let password_task = {
        let url = url.clone();
        let device = device.clone();
        tokio::spawn(async move {
            let mut ws = connect_url(&url).await;
            let hello = device_hello(
                &device,
                &[capability::DEVICE_AUTH],
                Some(json!({"kind": "password", "password": "hunter2"})),
                None,
            );
            admit(&mut ws, hello, Some(&device)).await
        })
    };
    sleep(Duration::from_millis(100)).await;

    let mut old_ws = connect(&running).await;
    let hello = device_hello(
        &device,
        &[capability::DEVICE_AUTH],
        None,
        Some(&invite.token),
    );
    let (frames, close) = admit(&mut old_ws, hello, Some(&device)).await;
    assert_eq!(close, None);
    let old_info = server_info_payload(&frames);
    let old_account = old_info["currentAccount"]["id"]
        .as_str()
        .unwrap()
        .to_string();
    let old_credential = old_info["currentCredentialId"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(old_account.starts_with("acc_"));

    let (frames, close) = password_task.await.expect("password task");
    assert_eq!(close, None);
    let info = server_info_payload(&frames);
    assert_eq!(info["currentAccount"]["id"], "owner");
    let new_credential = info["currentCredentialId"].as_str().unwrap();
    assert_ne!(new_credential, old_credential);

    // The old credential's live socket closes after the new admission.
    assert_eq!(
        close_of(&mut old_ws).await,
        (4401, "Credential revoked".into())
    );
    let alice = running
        .daemon
        .access
        .account_entry(&old_account, SystemTime::now())
        .unwrap();
    assert!(alice.credentials.unwrap().is_empty());
}

#[tokio::test]
async fn revoked_credential_and_account_rejection_reasons() {
    let home = Home::new("revoked-reasons");
    let running = running(&home, Some("hunter2")).await;
    let alice = create_invite(
        &running,
        InvitationTargetKind::NewAccount,
        None,
        Some("Alice"),
        None,
    );
    let alice_device = DeviceKeypair::generate().unwrap();
    let mut ws = connect(&running).await;
    let hello = device_hello(
        &alice_device,
        &[capability::DEVICE_AUTH],
        None,
        Some(&alice.token),
    );
    let (frames, close) = admit(&mut ws, hello, Some(&alice_device)).await;
    assert_eq!(close, None);
    let info = server_info_payload(&frames);
    assert_eq!(info["currentAccount"]["label"], "Alice");
    let alice_credential = info["currentCredentialId"].as_str().unwrap().to_string();
    running
        .daemon
        .access
        .revoke_credential(
            &alice_credential,
            Some(OWNER_ACCOUNT_ID),
            &OWNER_PERMISSIONS,
            SystemTime::now(),
        )
        .unwrap();
    let mut ws = connect(&running).await;
    let hello = device_hello(&alice_device, &[capability::DEVICE_AUTH], None, None);
    let (frames, close) = admit(&mut ws, hello, Some(&alice_device)).await;
    assert_eq!(rejection(&frames)["reason"], "credential_revoked");
    assert_eq!(
        rejection(&frames)["accepts"],
        json!(["password", "device_auth", "invite"])
    );
    assert_eq!(rejection(&frames)["message"], "Device signed out");
    assert_eq!(close, Some((4401, "Device access revoked".into())));

    let bob = create_invite(
        &running,
        InvitationTargetKind::NewAccount,
        None,
        Some("Bob"),
        None,
    );
    let bob_device = DeviceKeypair::generate().unwrap();
    let mut ws = connect(&running).await;
    let hello = device_hello(
        &bob_device,
        &[capability::DEVICE_AUTH],
        None,
        Some(&bob.token),
    );
    let (frames, close) = admit(&mut ws, hello, Some(&bob_device)).await;
    assert_eq!(close, None);
    let info = server_info_payload(&frames);
    let bob_account = info["currentAccount"]["id"].as_str().unwrap().to_string();
    running
        .daemon
        .access
        .revoke_account(&bob_account, OWNER_ACCOUNT_ID, SystemTime::now())
        .unwrap();
    let mut ws = connect(&running).await;
    let hello = device_hello(&bob_device, &[capability::DEVICE_AUTH], None, None);
    let (frames, close) = admit(&mut ws, hello, Some(&bob_device)).await;
    assert_eq!(rejection(&frames)["reason"], "account_revoked");
    assert_eq!(
        rejection(&frames)["accepts"],
        json!(["device_auth", "invite"])
    );
    assert_eq!(rejection(&frames)["message"], "Account is revoked");
    assert_eq!(close, Some((4401, "Account revoked".into())));
}

fn local_non_loopback_ip() -> IpAddr {
    for target in [
        "192.168.1.1:80",
        "192.168.0.1:80",
        "10.0.0.1:80",
        "172.16.0.1:80",
        "192.0.2.1:80",
        "8.8.8.8:53",
    ] {
        if let Ok(socket) = std::net::UdpSocket::bind("0.0.0.0:0")
            && socket.connect(target).is_ok()
            && let Ok(addr) = socket.local_addr()
            && !addr.ip().is_loopback()
            && !addr.ip().is_unspecified()
        {
            return addr.ip();
        }
    }
    panic!("no non-loopback IPv4 interface available for direct-route test");
}

/// Connects to the daemon from `source`, a non-loopback local address, so the
/// peer the daemon sees is direct while the TCP destination stays loopback.
async fn connect_from(running: &Running, source: IpAddr) -> Ws {
    let socket = tokio::net::TcpSocket::new_v4().expect("tcp socket");
    socket
        .bind(SocketAddr::new(source, 0))
        .expect("bind direct source");
    let stream = socket.connect(running.local_addr).await.expect("connect");
    let request = running.url().into_client_request().expect("request");
    let (ws, _) = tokio_tungstenite::client_async(request, MaybeTlsStream::Plain(stream))
        .await
        .expect("client handshake");
    ws
}

#[tokio::test]
async fn protected_direct_requires_invite_while_loopback_bypasses() {
    let home = Home::new("direct-protected");
    let daemon = open_daemon(&home, None);
    protect(&daemon);
    seed::demo(&daemon);
    let running = start(daemon).await.expect("start");
    let direct_ip = local_non_loopback_ip();

    let mut direct = connect_from(&running, direct_ip).await;
    let (frames, close) = admit(&mut direct, base_hello(), None).await;
    assert_eq!(rejection(&frames)["reason"], "auth_required");
    assert_eq!(
        rejection(&frames)["accepts"],
        json!(["device_auth", "invite"])
    );
    assert_eq!(rejection(&frames)["message"], "Invite required");
    assert_eq!(close, Some((4401, "Authentication required".into())));

    let mut local = connect(&running).await;
    let (frames, close) = admit(&mut local, base_hello(), None).await;
    assert_eq!(close, None);
    let info = server_info_payload(&frames);
    assert_eq!(info["currentAccount"]["id"], "owner");
    assert_eq!(
        running
            .daemon
            .connections
            .snapshot()
            .into_iter()
            .filter(|(_, view)| view.auth_method == AuthMethod::Unprotected)
            .map(|(_, view)| view.route)
            .collect::<Vec<_>>(),
        vec![AccessRoute::Local]
    );

    // A password is still required on loopback, and a wrong password on a
    // direct connection is still incorrect_password, not auth_required.
    let password_home = Home::new("direct-password");
    let daemon = open_daemon(&password_home, Some("hunter2"));
    protect(&daemon);
    let running = start(daemon).await.expect("start");

    let mut local = connect(&running).await;
    let (frames, _) = admit(&mut local, base_hello(), None).await;
    assert_eq!(rejection(&frames)["reason"], "password_required");

    let mut direct = connect_from(&running, direct_ip).await;
    let (frames, _) = admit(&mut direct, base_hello(), None).await;
    assert_eq!(rejection(&frames)["reason"], "password_required");

    let mut direct = connect_from(&running, direct_ip).await;
    let mut wrong = base_hello();
    wrong["auth"] = json!({"kind": "password", "password": "wrong"});
    let (frames, close) = admit(&mut direct, wrong, None).await;
    assert_eq!(rejection(&frames)["reason"], "incorrect_password");
    assert_eq!(close, Some((4401, "Incorrect password".into())));

    let mut direct = connect_from(&running, direct_ip).await;
    let mut right = base_hello();
    right["auth"] = json!({"kind": "password", "password": "hunter2"});
    let (frames, close) = admit(&mut direct, right, None).await;
    assert_eq!(close, None);
    assert_eq!(
        server_info_payload(&frames)["currentAccount"]["id"],
        "owner"
    );
    assert_eq!(
        running
            .daemon
            .connections
            .snapshot()
            .into_iter()
            .filter(|(_, view)| view.auth_method == AuthMethod::Password)
            .map(|(_, view)| view.route)
            .collect::<Vec<_>>(),
        vec![AccessRoute::Direct]
    );
}

#[tokio::test]
async fn throttled_ws_hello_closes_1013_and_http_bearer_returns_429() {
    let home = Home::new("throttle");
    let running = running(&home, Some("hunter2")).await;

    // Failures 1-4 are immediate; the 5th waits out the 500 ms gate, then
    // arms a 1000 ms gate for the next attempt.
    for _ in 0..5 {
        let mut ws = connect(&running).await;
        let mut hello = base_hello();
        hello["auth"] = json!({"kind": "password", "password": "wrong"});
        let (frames, close) = admit(&mut ws, hello, None).await;
        assert_eq!(rejection(&frames)["reason"], "incorrect_password");
        assert_eq!(close, Some((4401, "Incorrect password".into())));
    }

    let url = running.url();
    let waiting = tokio::spawn(async move {
        let mut ws = connect_url(&url).await;
        let mut hello = base_hello();
        hello["auth"] = json!({"kind": "password", "password": "wrong"});
        admit(&mut ws, hello, None).await
    });
    sleep(Duration::from_millis(100)).await;

    let http = upgrade(&running, &[("authorization", "Bearer hunter2")]).await;
    match http {
        Err(Error::Http(response)) => assert_eq!(response.status().as_u16(), 429),
        other => panic!("expected HTTP 429, got {other:?}"),
    }

    let mut ws = connect(&running).await;
    let mut hello = base_hello();
    hello["auth"] = json!({"kind": "password", "password": "hunter2"});
    let (frames, close) = admit(&mut ws, hello, None).await;
    assert!(
        frames.is_empty(),
        "no hello.rejected when throttled: {frames:?}"
    );
    assert_eq!(close, Some((1013, "Too many password attempts".into())));

    let (frames, close) = waiting.await.expect("task");
    assert_eq!(rejection(&frames)["reason"], "incorrect_password");
    assert_eq!(close, Some((4401, "Incorrect password".into())));
}

#[tokio::test]
async fn registry_closes_live_sockets_for_credential_account_and_evictions() {
    let home = Home::new("registry");
    let running = running(&home, None).await;
    let mut origin_ws = connect(&running).await;
    let (_, close) = admit(&mut origin_ws, base_hello(), None).await;
    assert_eq!(close, None);
    let origin_id = running
        .daemon
        .connections
        .snapshot()
        .into_iter()
        .map(|(id, _)| id)
        .max()
        .unwrap();

    let mut other_ws = connect(&running).await;
    let (_, close) = admit(&mut other_ws, base_hello(), None).await;
    assert_eq!(close, None);
    let other_id = running
        .daemon
        .connections
        .snapshot()
        .into_iter()
        .map(|(id, _)| id)
        .max()
        .unwrap();
    assert_ne!(origin_id, other_id);

    let invite = create_invite(
        &running,
        InvitationTargetKind::NewAccount,
        None,
        Some("Alice"),
        None,
    );
    let device = DeviceKeypair::generate().unwrap();
    let mut account_ws = connect(&running).await;
    let hello = device_hello(
        &device,
        &[capability::DEVICE_AUTH],
        None,
        Some(&invite.token),
    );
    let (frames, close) = admit(&mut account_ws, hello, Some(&device)).await;
    assert_eq!(close, None);
    let info = server_info_payload(&frames);
    let account_id = info["currentAccount"]["id"].as_str().unwrap().to_string();
    let credential_id = info["currentCredentialId"].as_str().unwrap().to_string();

    assert_eq!(
        running
            .daemon
            .connections
            .evict_unprotected(Some(origin_id), "Authentication required"),
        1
    );
    assert_eq!(
        close_of(&mut other_ws).await,
        (4401, "Authentication required".into())
    );
    // Origin and authenticated connections stay.
    assert!(
        running
            .daemon
            .connections
            .snapshot()
            .iter()
            .any(|(id, _)| *id == origin_id)
    );

    assert_eq!(
        running
            .daemon
            .connections
            .close_credential(&credential_id, "Credential revoked"),
        1
    );
    assert_eq!(
        close_of(&mut account_ws).await,
        (4401, "Credential revoked".into())
    );

    let mut account_ws2 = connect(&running).await;
    let hello = device_hello(&device, &[capability::DEVICE_AUTH], None, None);
    let (_, close) = admit(&mut account_ws2, hello, Some(&device)).await;
    assert_eq!(close, None);
    assert_eq!(
        running
            .daemon
            .connections
            .close_account(&account_id, "Account revoked"),
        1
    );
    assert_eq!(
        close_of(&mut account_ws2).await,
        (4401, "Account revoked".into())
    );

    assert_eq!(
        running
            .daemon
            .connections
            .close_ids(&[origin_id], "Session evicted"),
        1
    );
    assert_eq!(
        close_of(&mut origin_ws).await,
        (4401, "Session evicted".into())
    );
}
