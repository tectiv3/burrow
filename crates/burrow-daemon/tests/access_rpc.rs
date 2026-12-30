//! Access control RPC integration tests: the ten core requests, structured
//! deferred errors, account-change observation, policy/revocation/session
//! eviction, and pending-admission revocation.

use std::collections::VecDeque;
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::time::{Duration, SystemTime};

use burrow_daemon::auth::Password;
use burrow_daemon::device_auth::DeviceKeypair;
use burrow_daemon::{Config, Daemon, Running, start};
use burrow_protocol::access::Permission;
use burrow_protocol::envelope::hello_proof;
use burrow_protocol::hello::capability;
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

type Ws = WebSocketStream<MaybeTlsStream<TcpStream>>;
const WAIT: Duration = Duration::from_secs(5);

struct Home(PathBuf);

impl Home {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "burrow-access-rpc-{name}-{}",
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

async fn running(home: &Home, password: Option<&str>) -> Running {
    let mut config = home.config();
    config.password = password.and_then(Password::new);
    start(Daemon::open(config).expect("open daemon"))
        .await
        .expect("start")
}

async fn connect(running: &Running) -> Ws {
    let (ws, _) = connect_async(running.url().as_str())
        .await
        .expect("upgrade");
    ws
}

async fn send_json(ws: &mut Ws, frame: &Value) {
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

fn base_hello(client_id: &str) -> Value {
    json!({
        "type": "hello",
        "clientId": client_id,
        "clientType": "cli",
        "protocolVersion": 1,
        "appVersion": "access-rpc-test",
        "capabilities": {},
    })
}

fn device_hello(
    client_id: &str,
    device: &DeviceKeypair,
    caps: &[&str],
    auth: Option<Value>,
    invite: Option<&str>,
) -> Value {
    let mut hello = base_hello(client_id);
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
        "label": "Access RPC Device",
    });
    hello
}

/// Sends `hello`, answering a device challenge for `device` when one arrives,
/// and collects frames until `server_info` or close.
async fn admit_raw(
    ws: &mut Ws,
    hello: Value,
    device: Option<&DeviceKeypair>,
) -> (Vec<Value>, Option<(u16, String)>) {
    send_json(ws, &hello).await;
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
                    send_json(ws, &hello_proof(signature)).await;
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

fn server_info(frames: &[Value]) -> Value {
    frames
        .iter()
        .find(|frame| frame["message"]["payload"]["status"] == "server_info")
        .expect("server_info frame")["message"]["payload"]
        .clone()
}

struct Client {
    ws: Ws,
    inbox: VecDeque<Value>,
    next_id: u64,
}

impl Client {
    async fn open(
        running: &Running,
        hello: Value,
        device: Option<&DeviceKeypair>,
    ) -> (Self, Value) {
        let mut ws = connect(running).await;
        let (frames, close) = admit_raw(&mut ws, hello, device).await;
        assert_eq!(close, None, "unexpected close during admission: {frames:?}");
        let info = server_info(&frames);
        (
            Self {
                ws,
                inbox: VecDeque::new(),
                next_id: 0,
            },
            info,
        )
    }

    async fn read_network(&mut self) -> Value {
        loop {
            match next_message(&mut self.ws).await {
                Message::Text(text) => {
                    return serde_json::from_str(text.as_str()).expect("json");
                }
                Message::Close(frame) => panic!("unexpected close: {frame:?}"),
                _ => {}
            }
        }
    }

    async fn request(&mut self, kind: &str, params: Value) -> Value {
        self.next_id += 1;
        let id = format!("req_{}", self.next_id);
        let mut message = json!({"type": kind, "requestId": id});
        if let Some(params) = params.as_object() {
            for (key, value) in params {
                message[key] = value.clone();
            }
        }
        send_json(
            &mut self.ws,
            &json!({"type": "session", "message": message}),
        )
        .await;
        loop {
            if let Some(index) = self.inbox.iter().position(|frame| {
                frame["message"]["payload"]["requestId"].as_str() == Some(id.as_str())
            }) {
                return self.inbox.remove(index).unwrap()["message"].clone();
            }
            let frame = self.read_network().await;
            self.inbox.push_back(frame);
        }
    }

    async fn event(&mut self, kind: &str) -> Value {
        loop {
            if let Some(index) = self
                .inbox
                .iter()
                .position(|frame| frame["type"] == "session" && frame["message"]["type"] == kind)
            {
                return self.inbox.remove(index).unwrap()["message"].clone();
            }
            let frame = self.read_network().await;
            self.inbox.push_back(frame);
        }
    }

    async fn close_code(&mut self) -> (u16, String) {
        loop {
            match timeout(WAIT, self.ws.next())
                .await
                .expect("close in time")
                .expect("open")
                .expect("frame")
            {
                Message::Text(text) => {
                    let frame: Value = serde_json::from_str(text.as_str()).expect("json");
                    self.inbox.push_back(frame);
                }
                Message::Close(Some(close)) => {
                    return (close.code.into(), close.reason.to_string());
                }
                Message::Close(None) => panic!("no close code"),
                _ => {}
            }
        }
    }

    async fn expect_no_frame(&mut self, duration: Duration) {
        assert!(self.inbox.is_empty(), "unexpected buffered frames");
        match timeout(duration, self.ws.next()).await {
            Err(_) => {}
            Ok(Some(Ok(message))) => panic!("unexpected frame: {message:?}"),
            Ok(other) => panic!("unexpected stream end: {other:?}"),
        }
    }
}

fn rejection(frames: &[Value]) -> &Value {
    frames
        .iter()
        .find(|frame| frame["type"] == "hello.rejected")
        .expect("hello.rejected frame")
}

fn owner_permissions() -> Value {
    serde_json::to_value(Permission::ALL).unwrap()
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

fn invitation_token(response: &Value) -> String {
    assert_eq!(
        response["type"], "access.invitation.create.response",
        "{response}"
    );
    response["payload"]["token"].as_str().unwrap().to_string()
}

#[tokio::test]
async fn status_list_update_observe_release_and_deferred_errors() {
    let home = Home::new("core");
    let running = running(&home, None).await;
    let (mut owner, _) = Client::open(&running, base_hello("cid_owner_core"), None).await;

    let status = owner.request("access.status.get.request", json!({})).await;
    assert_eq!(status["type"], "access.status.get.response", "{status}");
    assert_eq!(status["payload"]["policy"]["mode"], "open");
    assert_eq!(status["payload"]["policy"]["relayRequiresAuth"], false);
    assert_eq!(status["payload"]["currentAccount"]["id"], "owner");
    assert_eq!(status["payload"]["currentAccount"]["label"], "Owner");
    assert_eq!(
        status["payload"]["currentAccount"]["avatarRevision"],
        Value::Null
    );
    assert_eq!(
        status["payload"]["currentAccount"]["permissions"],
        owner_permissions()
    );

    let list = owner
        .request("access.accounts.list.request", json!({}))
        .await;
    assert_eq!(list["type"], "access.accounts.list.response", "{list}");
    assert!(list["payload"].get("subscriptionId").is_none());
    assert_eq!(list["payload"]["accounts"].as_array().unwrap().len(), 1);
    assert_eq!(list["payload"]["accounts"][0]["id"], "owner");
    assert_eq!(
        list["payload"]["accounts"][0]["permissions"],
        owner_permissions()
    );
    assert_eq!(list["payload"]["accounts"][0]["credentials"], json!([]));
    assert_eq!(list["payload"]["invitations"], json!([]));

    let observed = owner
        .request("access.accounts.list.request", json!({"observe": true}))
        .await;
    let subscription_id = observed["payload"]["subscriptionId"]
        .as_str()
        .expect("subscriptionId")
        .to_string();

    let renamed = owner
        .request("access.account.update.request", json!({"label": "Mo"}))
        .await;
    assert_eq!(
        renamed["type"], "access.account.update.response",
        "{renamed}"
    );
    assert_eq!(renamed["payload"]["account"]["label"], "Mo");
    let changed = owner.event("access.accounts.changed").await;
    assert_eq!(
        changed["payload"]["subscriptionId"],
        subscription_id.as_str()
    );
    assert_eq!(changed["payload"]["accounts"][0]["label"], "Mo");

    // Supplying the owner permission set unchanged is accepted.
    let same_permissions = owner
        .request(
            "access.account.update.request",
            json!({"permissions": owner_permissions()}),
        )
        .await;
    assert_eq!(
        same_permissions["type"], "access.account.update.response",
        "{same_permissions}"
    );
    assert_eq!(
        same_permissions["payload"]["account"]["permissions"],
        owner_permissions()
    );
    owner.event("access.accounts.changed").await;

    // Restricted permissions are refused with permission_denied.
    let restricted = owner
        .request(
            "access.account.update.request",
            json!({"permissions": ["daemon.read"]}),
        )
        .await;
    assert_eq!(restricted["type"], "rpc_error", "{restricted}");
    assert_eq!(restricted["payload"]["code"], "permission_denied");

    // Metadata patches replace top-level keys and null removes.
    let patched = owner
        .request(
            "access.account.update.request",
            json!({"metadata": {"unixUser": "mo", "temp": true}}),
        )
        .await;
    assert_eq!(patched["payload"]["account"]["metadata"]["unixUser"], "mo");
    owner.event("access.accounts.changed").await;
    let unpatched = owner
        .request(
            "access.account.update.request",
            json!({"metadata": {"temp": null}}),
        )
        .await;
    let metadata = &unpatched["payload"]["account"]["metadata"];
    assert_eq!(metadata["unixUser"], "mo");
    assert!(metadata.get("temp").is_none());
    owner.event("access.accounts.changed").await;

    // subscription.release stops the observe stream.
    let released = owner
        .request(
            "subscription.release.request",
            json!({"subscriptionId": subscription_id}),
        )
        .await;
    assert_eq!(
        released["type"], "subscription.release.response",
        "{released}"
    );
    let renamed = owner
        .request("access.account.update.request", json!({"label": "After"}))
        .await;
    assert_eq!(
        renamed["type"], "access.account.update.response",
        "{renamed}"
    );
    owner.expect_no_frame(Duration::from_millis(150)).await;

    for kind in [
        "access.account.avatar.set.request",
        "access.account.avatar.get.request",
        "access.account.upsert_external.request",
        "access.session.set_scope.request",
    ] {
        let response = owner.request(kind, json!({})).await;
        assert_eq!(response["type"], "rpc_error", "{kind}: {response}");
        assert_eq!(response["payload"]["code"], "invalid_input");
        assert_eq!(response["payload"]["requestType"], kind);
        assert!(
            response["payload"]["error"]
                .as_str()
                .unwrap()
                .contains("not supported"),
            "{kind}: {response}"
        );
        assert!(response["payload"]["requestId"].is_string());
    }
    drop(owner);
    running.shutdown().await;
}

#[tokio::test]
async fn policy_set_enrolls_device_evicts_unprotected_and_exempts_origin() {
    let home = Home::new("policy");
    let running = running(&home, None).await;
    let direct_ip = local_non_loopback_ip();
    let owner_device = DeviceKeypair::generate().unwrap();

    // Direct proven-device connection in open mode: admitted unprotected.
    let mut ws = connect_from(&running, direct_ip).await;
    let hello = device_hello(
        "cid_direct_owner",
        &owner_device,
        &[capability::DEVICE_AUTH],
        None,
        None,
    );
    let (frames, close) = admit_raw(&mut ws, hello, Some(&owner_device)).await;
    assert_eq!(close, None, "{frames:?}");
    let info = server_info(&frames);
    assert_eq!(info["currentCredentialId"], Value::Null);
    let mut owner = Client {
        ws,
        inbox: VecDeque::new(),
        next_id: 0,
    };

    let (mut anon, _) = Client::open(&running, base_hello("cid_anon_local"), None).await;

    let invite = owner
        .request(
            "access.invitation.create.request",
            json!({
                "targetKind": "new_account",
                "targetLabel": "Alice",
                "targetPermissions": owner_permissions(),
            }),
        )
        .await;
    let token = invitation_token(&invite);
    let alice_device = DeviceKeypair::generate().unwrap();
    let (mut alice, alice_info) = Client::open(
        &running,
        device_hello(
            "cid_alice_protected",
            &alice_device,
            &[capability::DEVICE_AUTH],
            None,
            Some(&token),
        ),
        Some(&alice_device),
    )
    .await;
    assert_eq!(alice_info["currentAccount"]["label"], "Alice");

    let policy = owner
        .request("access.policy.set.request", json!({"mode": "protected"}))
        .await;
    assert_eq!(policy["type"], "access.policy.set.response", "{policy}");
    assert_eq!(policy["payload"]["policy"]["mode"], "protected");
    assert_eq!(policy["payload"]["policy"]["relayRequiresAuth"], true);
    let enrolled = policy["payload"]["enrolledCredentialId"]
        .as_str()
        .expect("enrolled credential")
        .to_string();
    assert!(enrolled.starts_with("cred_"));
    assert_eq!(policy["payload"]["disconnectedSessionCount"], 1);

    // Origin gets its response and stays open; the unproven connection closes
    // with 4401; the invite-authenticated account survives.
    assert_eq!(
        owner.request("access.status.get.request", json!({})).await["type"],
        "access.status.get.response"
    );
    assert_eq!(
        anon.close_code().await,
        (4401, "Authentication required".into())
    );
    assert_eq!(
        alice.request("access.status.get.request", json!({})).await["type"],
        "access.status.get.response"
    );

    let snapshot = running.daemon.connections.snapshot();
    let view = snapshot
        .iter()
        .find(|(_, view)| {
            view.account_id == "owner"
                && view.auth_method == burrow_daemon::auth::AuthMethod::Credential
        })
        .expect("origin adopted enrolled credential")
        .1
        .clone();
    assert_eq!(view.credential_id.as_deref(), Some(enrolled.as_str()));

    let accounts = owner
        .request("access.accounts.list.request", json!({}))
        .await;
    let credentials = accounts["payload"]["accounts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|account| account["id"] == "owner")
        .unwrap()["credentials"]
        .as_array()
        .unwrap()
        .clone();
    assert!(
        credentials
            .iter()
            .any(|credential| credential["id"] == enrolled.as_str()),
        "{credentials:?}"
    );

    // Protected mode rejects a new direct unprotected admission.
    let mut direct = connect_from(&running, direct_ip).await;
    let (frames, close) = admit_raw(&mut direct, base_hello("cid_direct_denied"), None).await;
    assert_eq!(rejection(&frames)["reason"], "auth_required");
    assert_eq!(close, Some((4401, "Authentication required".into())));

    drop((owner, anon, alice));
    running.shutdown().await;
}

#[tokio::test]
async fn observe_receives_invite_account_credential_and_password_enrollment_changes() {
    let home = Home::new("observe");
    let running = running(&home, Some("hunter2")).await;
    let (mut observer, _) = Client::open(
        &running,
        {
            let mut hello = base_hello("cid_observer");
            hello["auth"] = json!({"kind": "password", "password": "hunter2"});
            hello
        },
        None,
    )
    .await;
    let observed = observer
        .request("access.accounts.list.request", json!({"observe": true}))
        .await;
    let subscription_id = observed["payload"]["subscriptionId"]
        .as_str()
        .expect("subscriptionId")
        .to_string();

    let invite = observer
        .request(
            "access.invitation.create.request",
            json!({
                "targetKind": "new_account",
                "targetLabel": "Alice",
                "targetPermissions": owner_permissions(),
            }),
        )
        .await;
    let token = invitation_token(&invite);
    let invite_id = invite["payload"]["invitation"]["id"]
        .as_str()
        .unwrap()
        .to_string();
    let changed = observer.event("access.accounts.changed").await;
    assert_eq!(
        changed["payload"]["subscriptionId"],
        subscription_id.as_str()
    );
    assert_eq!(
        changed["payload"]["invitations"].as_array().unwrap().len(),
        1
    );

    let revoked = observer
        .request(
            "access.invitation.revoke.request",
            json!({"invitationId": invite_id}),
        )
        .await;
    assert_eq!(revoked["payload"]["revoked"], true);
    let changed = observer.event("access.accounts.changed").await;
    assert_eq!(changed["payload"]["invitations"], json!([]));

    let invite = observer
        .request(
            "access.invitation.create.request",
            json!({
                "targetKind": "new_account",
                "targetLabel": "Bob",
                "targetPermissions": owner_permissions(),
            }),
        )
        .await;
    let token_bob = invitation_token(&invite);
    observer.event("access.accounts.changed").await;

    let bob_device = DeviceKeypair::generate().unwrap();
    let (mut bob, bob_info) = Client::open(
        &running,
        device_hello(
            "cid_bob",
            &bob_device,
            &[capability::DEVICE_AUTH],
            None,
            Some(&token_bob),
        ),
        Some(&bob_device),
    )
    .await;
    let bob_account = bob_info["currentAccount"]["id"]
        .as_str()
        .unwrap()
        .to_string();
    let bob_credential = bob_info["currentCredentialId"]
        .as_str()
        .unwrap()
        .to_string();
    let changed = observer.event("access.accounts.changed").await;
    assert!(
        changed["payload"]["accounts"]
            .as_array()
            .unwrap()
            .iter()
            .any(|account| account["label"] == "Bob"),
        "{changed}"
    );
    assert_eq!(changed["payload"]["invitations"], json!([]));

    let updated = observer
        .request(
            "access.account.update.request",
            json!({"accountId": bob_account, "label": "Bobby"}),
        )
        .await;
    assert_eq!(updated["payload"]["account"]["label"], "Bobby");
    let changed = observer.event("access.accounts.changed").await;
    assert!(
        changed["payload"]["accounts"]
            .as_array()
            .unwrap()
            .iter()
            .any(|account| account["id"] == bob_account.as_str() && account["label"] == "Bobby")
    );

    let revoked = observer
        .request(
            "access.credential.revoke.request",
            json!({"credentialId": bob_credential}),
        )
        .await;
    assert_eq!(revoked["payload"]["revoked"], true);
    let changed = observer.event("access.accounts.changed").await;
    let bob_entry = changed["payload"]["accounts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|account| account["id"] == bob_account.as_str())
        .unwrap();
    assert_eq!(bob_entry["credentials"], json!([]));
    assert_eq!(bob.close_code().await, (4401, "Credential revoked".into()));

    let invite = observer
        .request(
            "access.invitation.create.request",
            json!({
                "targetKind": "new_account",
                "targetLabel": "Carol",
                "targetPermissions": owner_permissions(),
            }),
        )
        .await;
    let token_carol = invitation_token(&invite);
    observer.event("access.accounts.changed").await;
    let carol_device = DeviceKeypair::generate().unwrap();
    let (mut carol, carol_info) = Client::open(
        &running,
        device_hello(
            "cid_carol",
            &carol_device,
            &[capability::DEVICE_AUTH],
            None,
            Some(&token_carol),
        ),
        Some(&carol_device),
    )
    .await;
    let carol_account = carol_info["currentAccount"]["id"]
        .as_str()
        .unwrap()
        .to_string();
    observer.event("access.accounts.changed").await;

    let revoked = observer
        .request(
            "access.account.revoke.request",
            json!({"accountId": carol_account}),
        )
        .await;
    assert_eq!(revoked["payload"]["revoked"], true);
    let changed = observer.event("access.accounts.changed").await;
    assert!(
        changed["payload"]["accounts"]
            .as_array()
            .unwrap()
            .iter()
            .all(|account| account["id"] != carol_account.as_str())
    );
    assert_eq!(carol.close_code().await, (4401, "Account revoked".into()));

    // Password + proven device enrollment during admission emits changed.
    let phone_device = DeviceKeypair::generate().unwrap();
    let (phone, phone_info) = Client::open(
        &running,
        device_hello(
            "cid_phone",
            &phone_device,
            &[capability::DEVICE_AUTH],
            Some(json!({"kind": "password", "password": "hunter2"})),
            None,
        ),
        Some(&phone_device),
    )
    .await;
    let phone_credential = phone_info["currentCredentialId"]
        .as_str()
        .unwrap()
        .to_string();
    let changed = observer.event("access.accounts.changed").await;
    let owner_entry = changed["payload"]["accounts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|account| account["id"] == "owner")
        .unwrap();
    assert!(
        owner_entry["credentials"]
            .as_array()
            .unwrap()
            .iter()
            .any(|credential| credential["id"] == phone_credential.as_str()),
        "{changed}"
    );

    drop((observer, phone, bob, carol));
    let _ = token;
    running.shutdown().await;
}

#[tokio::test]
async fn credential_and_account_revocation_cascade_and_self_revoke_receipt() {
    let home = Home::new("revoke");
    let running = running(&home, None).await;
    let (mut owner, _) = Client::open(&running, base_hello("cid_owner_revoke"), None).await;

    let invite = owner
        .request(
            "access.invitation.create.request",
            json!({
                "targetKind": "new_account",
                "targetLabel": "Guest",
                "targetPermissions": owner_permissions(),
            }),
        )
        .await;
    let token = invitation_token(&invite);
    let guest_device = DeviceKeypair::generate().unwrap();
    let (mut guest, guest_info) = Client::open(
        &running,
        device_hello(
            "cid_guest",
            &guest_device,
            &[capability::DEVICE_AUTH],
            None,
            Some(&token),
        ),
        Some(&guest_device),
    )
    .await;
    let guest_account = guest_info["currentAccount"]["id"]
        .as_str()
        .unwrap()
        .to_string();
    let guest_credential = guest_info["currentCredentialId"]
        .as_str()
        .unwrap()
        .to_string();

    // Self-revoke: response arrives before the 4401 close.
    let self_revoke = guest
        .request(
            "access.credential.revoke.request",
            json!({"credentialId": guest_credential}),
        )
        .await;
    assert_eq!(
        self_revoke["type"], "access.credential.revoke.response",
        "{self_revoke}"
    );
    assert_eq!(
        self_revoke["payload"]["credentialId"],
        guest_credential.as_str()
    );
    assert_eq!(self_revoke["payload"]["revoked"], true);
    assert_eq!(
        guest.close_code().await,
        (4401, "Credential revoked".into())
    );

    // Unknown and already-revoked ids return revoked:false.
    for credential_id in ["cred_missing", guest_credential.as_str()] {
        let response = owner
            .request(
                "access.credential.revoke.request",
                json!({"credentialId": credential_id}),
            )
            .await;
        assert_eq!(response["type"], "access.credential.revoke.response");
        assert_eq!(response["payload"]["revoked"], false, "{response}");
        assert_eq!(response["payload"]["credentialId"], credential_id);
    }

    // Account revoke: owner cannot be revoked, unknown returns false, and a
    // real account revoke cascades credentials and pending invitations.
    let owner_revoke = owner
        .request(
            "access.account.revoke.request",
            json!({"accountId": "owner"}),
        )
        .await;
    assert_eq!(owner_revoke["type"], "rpc_error");
    assert_eq!(owner_revoke["payload"]["code"], "cannot_revoke_owner");
    let missing = owner
        .request(
            "access.account.revoke.request",
            json!({"accountId": "acc_missing"}),
        )
        .await;
    assert_eq!(missing["payload"]["revoked"], false);

    // Re-admit Guest with a new invite (adds another device credential).
    let invite_existing = owner
        .request(
            "access.invitation.create.request",
            json!({
                "targetKind": "existing_account",
                "targetAccountId": guest_account,
            }),
        )
        .await;
    let existing_token = invitation_token(&invite_existing);
    let guest_device2 = DeviceKeypair::generate().unwrap();
    let (mut guest2, guest2_info) = Client::open(
        &running,
        device_hello(
            "cid_guest2",
            &guest_device2,
            &[capability::DEVICE_AUTH],
            None,
            Some(&existing_token),
        ),
        Some(&guest_device2),
    )
    .await;
    assert_eq!(guest2_info["currentAccount"]["id"], guest_account.as_str());
    let guest_credential2 = guest2_info["currentCredentialId"]
        .as_str()
        .unwrap()
        .to_string();

    let pending = owner
        .request(
            "access.invitation.create.request",
            json!({
                "targetKind": "existing_account",
                "targetAccountId": guest_account,
            }),
        )
        .await;
    assert_eq!(pending["type"], "access.invitation.create.response");

    let revoked = owner
        .request(
            "access.account.revoke.request",
            json!({"accountId": guest_account}),
        )
        .await;
    assert_eq!(
        revoked["type"], "access.account.revoke.response",
        "{revoked}"
    );
    assert_eq!(revoked["payload"]["accountId"], guest_account.as_str());
    assert_eq!(revoked["payload"]["revoked"], true);
    assert_eq!(guest2.close_code().await, (4401, "Account revoked".into()));

    let invitations = owner
        .request("access.invitation.list.request", json!({}))
        .await;
    assert_eq!(invitations["payload"]["invitations"], json!([]));
    let accounts = owner
        .request("access.accounts.list.request", json!({}))
        .await;
    assert!(
        accounts["payload"]["accounts"]
            .as_array()
            .unwrap()
            .iter()
            .all(|account| account["id"] != guest_account.as_str())
    );
    let entry = running
        .daemon
        .access
        .account_entry(&guest_account, SystemTime::now())
        .expect("revoked account still in state");
    assert!(
        entry
            .credentials
            .unwrap_or_default()
            .iter()
            .all(|credential| credential.revoked_at.is_some()),
        "all credentials revoked"
    );
    assert!(
        running
            .daemon
            .access
            .credential_entry(&guest_credential2)
            .unwrap()
            .revoked_at
            .is_some()
    );

    // A revoked device cannot be admitted again.
    let mut ws = connect(&running).await;
    let hello = device_hello(
        "cid_guest_revoked",
        &guest_device,
        &[capability::DEVICE_AUTH],
        None,
        None,
    );
    let (frames, close) = admit_raw(&mut ws, hello, Some(&guest_device)).await;
    assert_eq!(rejection(&frames)["reason"], "account_revoked");
    assert_eq!(close, Some((4401, "Account revoked".into())));

    drop(owner);
    running.shutdown().await;
}

#[tokio::test]
async fn invitations_validation_and_session_evict_by_session_and_account() {
    let home = Home::new("invites-session");
    let running = running(&home, None).await;
    let (mut owner, _) = Client::open(&running, base_hello("cid_owner_session"), None).await;

    let invalid = owner
        .request(
            "access.invitation.create.request",
            json!({
                "targetKind": "new_account",
                "targetPermissions": owner_permissions(),
            }),
        )
        .await;
    assert_eq!(invalid["type"], "rpc_error");
    assert_eq!(invalid["payload"]["code"], "invalid_input");

    let restricted = owner
        .request(
            "access.invitation.create.request",
            json!({
                "targetKind": "new_account",
                "targetLabel": "Restricted",
                "targetPermissions": ["daemon.read"],
            }),
        )
        .await;
    assert_eq!(restricted["type"], "rpc_error");
    assert_eq!(restricted["payload"]["code"], "permission_denied");

    let missing_account = owner
        .request(
            "access.invitation.create.request",
            json!({
                "targetKind": "existing_account",
                "targetAccountId": "acc_missing",
            }),
        )
        .await;
    assert_eq!(missing_account["type"], "rpc_error");
    assert_eq!(missing_account["payload"]["code"], "account_not_found");

    let created = owner
        .request(
            "access.invitation.create.request",
            json!({
                "targetKind": "new_account",
                "targetLabel": "Alice",
                "targetPermissions": owner_permissions(),
                "expiresInMs": 60_000,
            }),
        )
        .await;
    assert_eq!(created["type"], "access.invitation.create.response");
    let token = invitation_token(&created);
    let invite_id = created["payload"]["invitation"]["id"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(token.starts_with("paseo_inv_"));
    assert!(invite_id.starts_with("inv_"));
    assert_eq!(
        created["payload"]["invitation"]["targetKind"],
        "new_account"
    );
    assert_eq!(created["payload"]["invitation"]["targetLabel"], "Alice");

    let listed = owner
        .request("access.invitation.list.request", json!({}))
        .await;
    assert_eq!(listed["type"], "access.invitation.list.response");
    assert_eq!(
        listed["payload"]["invitations"].as_array().unwrap().len(),
        1
    );
    assert_eq!(
        listed["payload"]["invitations"][0]["id"],
        invite_id.as_str()
    );

    let unknown_revoke = owner
        .request(
            "access.invitation.revoke.request",
            json!({"invitationId": "inv_missing"}),
        )
        .await;
    assert_eq!(unknown_revoke["payload"]["revoked"], false);

    let revoked = owner
        .request(
            "access.invitation.revoke.request",
            json!({"invitationId": invite_id}),
        )
        .await;
    assert_eq!(revoked["type"], "access.invitation.revoke.response");
    assert_eq!(revoked["payload"]["revoked"], true);
    let listed = owner
        .request("access.invitation.list.request", json!({}))
        .await;
    assert_eq!(listed["payload"]["invitations"], json!([]));

    // Evict validation.
    for params in [
        json!({}),
        json!({"sessionId": "s", "accountId": "a"}),
        json!({"sessionId": "  ", "accountId": ""}),
    ] {
        let invalid = owner.request("access.session.evict.request", params).await;
        assert_eq!(invalid["type"], "rpc_error", "{invalid}");
        assert_eq!(invalid["payload"]["code"], "invalid_input");
        assert_eq!(
            invalid["payload"]["error"],
            "Specify exactly one of sessionId or accountId"
        );
    }

    let invite = owner
        .request(
            "access.invitation.create.request",
            json!({
                "targetKind": "new_account",
                "targetLabel": "Alice",
                "targetPermissions": owner_permissions(),
            }),
        )
        .await;
    let token = invitation_token(&invite);
    let alice_device = DeviceKeypair::generate().unwrap();
    let (mut alice, alice_info) = Client::open(
        &running,
        device_hello(
            "cid_alice_session",
            &alice_device,
            &[capability::DEVICE_AUTH],
            None,
            Some(&token),
        ),
        Some(&alice_device),
    )
    .await;
    let alice_account = alice_info["currentAccount"]["id"]
        .as_str()
        .unwrap()
        .to_string();

    let evicted = owner
        .request(
            "access.session.evict.request",
            json!({"sessionId": "cid_alice_session"}),
        )
        .await;
    assert_eq!(
        evicted["type"], "access.session.evict.response",
        "{evicted}"
    );
    assert_eq!(evicted["payload"]["evicted"], 1);
    assert_eq!(alice.close_code().await, (4401, "Session evicted".into()));

    // Saved credential reconnect, then evict by accountId.
    let (mut alice2, _) = Client::open(
        &running,
        device_hello(
            "cid_alice_second",
            &alice_device,
            &[capability::DEVICE_AUTH],
            None,
            None,
        ),
        Some(&alice_device),
    )
    .await;
    let evicted = owner
        .request(
            "access.session.evict.request",
            json!({"accountId": alice_account}),
        )
        .await;
    assert_eq!(evicted["payload"]["evicted"], 1);
    assert_eq!(alice2.close_code().await, (4401, "Session evicted".into()));

    let no_connections = owner
        .request(
            "access.session.evict.request",
            json!({"accountId": alice_account}),
        )
        .await;
    assert_eq!(no_connections["payload"]["evicted"], 0);

    drop(owner);
    running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pending_admission_matching_revoked_credential_or_account_is_dropped() {
    let home = Home::new("pending-revoke");
    let running = running(&home, None).await;
    let (mut owner, _) = Client::open(&running, base_hello("cid_owner_pending"), None).await;

    // Pending admission whose credential is revoked before it reaches session.
    let invite = owner
        .request(
            "access.invitation.create.request",
            json!({
                "targetKind": "new_account",
                "targetLabel": "PendingCred",
                "targetPermissions": owner_permissions(),
            }),
        )
        .await;
    let token = invitation_token(&invite);
    let device = DeviceKeypair::generate().unwrap();
    let gate = running.daemon.config.barriers.arm("access-after-register");
    let url = running.url();
    let hello = device_hello(
        "cid_pending_cred",
        &device,
        &[capability::DEVICE_AUTH],
        None,
        Some(&token),
    );
    let device_task = device.clone();
    let url_task = url.clone();
    let pending = tokio::spawn(async move {
        let mut ws = connect_url(&url_task).await;
        admit_raw(&mut ws, hello, Some(&device_task)).await
    });
    gate.reached().await;
    let accounts = owner
        .request("access.accounts.list.request", json!({}))
        .await;
    let pending_account = accounts["payload"]["accounts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|account| account["label"] == "PendingCred")
        .expect("pending account exists");
    let pending_credential = pending_account["credentials"][0]["id"]
        .as_str()
        .unwrap()
        .to_string();
    let revoked = owner
        .request(
            "access.credential.revoke.request",
            json!({"credentialId": pending_credential}),
        )
        .await;
    assert_eq!(revoked["payload"]["revoked"], true);
    gate.release();
    let (frames, close) = pending.await.expect("pending task");
    assert!(server_info_opt(&frames).is_none(), "{frames:?}");
    assert_eq!(close, Some((4401, "Credential revoked".into())));

    // Pending admission whose account is revoked before it reaches session.
    let invite = owner
        .request(
            "access.invitation.create.request",
            json!({
                "targetKind": "new_account",
                "targetLabel": "PendingAccount",
                "targetPermissions": owner_permissions(),
            }),
        )
        .await;
    let token = invitation_token(&invite);
    let device = DeviceKeypair::generate().unwrap();
    let gate = running.daemon.config.barriers.arm("access-after-register");
    let hello = device_hello(
        "cid_pending_account",
        &device,
        &[capability::DEVICE_AUTH],
        None,
        Some(&token),
    );
    let device_task = device.clone();
    let url_task = url.clone();
    let pending = tokio::spawn(async move {
        let mut ws = connect_url(&url_task).await;
        admit_raw(&mut ws, hello, Some(&device_task)).await
    });
    gate.reached().await;
    let accounts = owner
        .request("access.accounts.list.request", json!({}))
        .await;
    let pending_account = accounts["payload"]["accounts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|account| account["label"] == "PendingAccount")
        .expect("pending account exists");
    let pending_account_id = pending_account["id"].as_str().unwrap().to_string();
    let revoked = owner
        .request(
            "access.account.revoke.request",
            json!({"accountId": pending_account_id}),
        )
        .await;
    assert_eq!(revoked["payload"]["revoked"], true);
    gate.release();
    let (frames, close) = pending.await.expect("pending task");
    assert!(server_info_opt(&frames).is_none(), "{frames:?}");
    assert_eq!(close, Some((4401, "Account revoked".into())));

    drop(owner);
    running.shutdown().await;
}

fn server_info_opt(frames: &[Value]) -> Option<Value> {
    frames
        .iter()
        .find(|frame| frame["message"]["payload"]["status"] == "server_info")
        .map(|frame| frame["message"]["payload"].clone())
}

async fn connect_url(url: &str) -> Ws {
    let (ws, _) = connect_async(url).await.expect("connect");
    ws
}
