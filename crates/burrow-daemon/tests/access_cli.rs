//! `burrow access` against a real daemon, plus invite redemption and route
//! protection through raw WebSocket clients.

use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::process::{Command, Output};
use std::time::Duration;

use burrow_daemon::device_auth::DeviceKeypair;
use burrow_daemon::{Config, Daemon, Running, start};
use burrow_protocol::envelope::hello_proof;
use burrow_protocol::hello::capability;
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

const WAIT: Duration = Duration::from_secs(5);

struct Home(PathBuf);

impl Home {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "burrow-access-cli-{name}-{}",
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

async fn running(home: &Home) -> Running {
    start(Daemon::open(home.config()).expect("open daemon"))
        .await
        .expect("start")
}

/// Runs the real binary with `--home` and the subcommand's `--host`, with
/// this host's Paseo environment removed.
fn run_cli(home: &Home, host: &str, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_burrow"))
        .arg("--home")
        .arg(&home.0)
        .arg("access")
        .args(args)
        .arg("--host")
        .arg(host)
        .env("HOME", &home.0)
        .env_remove("PASEO_HOST")
        .env_remove("PASEO_PASSWORD")
        .env_remove("PASEO_HOME")
        .env_remove("BURROW_HOME")
        .env_remove("BURROW_LISTEN")
        .output()
        .expect("run burrow access")
}

fn cli_ok(home: &Home, host: &str, args: &[&str]) -> String {
    let out = run_cli(home, host, args);
    assert!(
        out.status.success(),
        "burrow access {args:?} failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).into_owned()
}

fn cli_err(home: &Home, host: &str, args: &[&str]) -> String {
    let out = run_cli(home, host, args);
    assert!(
        !out.status.success(),
        "burrow access {args:?} unexpectedly succeeded: {}",
        String::from_utf8_lossy(&out.stdout)
    );
    String::from_utf8_lossy(&out.stderr).into_owned()
}

fn line_value<'a>(text: &'a str, prefix: &str) -> &'a str {
    text.lines()
        .find_map(|line| line.strip_prefix(prefix))
        .unwrap_or_else(|| panic!("no line starting with {prefix:?} in:\n{text}"))
}

fn json_cli(home: &Home, host: &str, args: &[&str]) -> Value {
    let text = cli_ok(home, host, args);
    serde_json::from_str(&text).unwrap_or_else(|err| panic!("not JSON ({err}): {text}"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn invite_duration_cli_rejects_bad_expiry_and_target() {
    let home = Home::new("bad-args");
    let running = running(&home).await;
    let host = running.local_addr.to_string();

    let err = cli_err(
        &home,
        &host,
        &["invite", "--account", "Alice", "--expires", "31d"],
    );
    assert!(err.contains("30d"), "{err}");
    let err = cli_err(
        &home,
        &host,
        &["invite", "--account", "Alice", "--expires", "0"],
    );
    assert!(err.contains("duration"), "{err}");
    let err = cli_err(
        &home,
        &host,
        &["invite", "--account", "Alice", "--expires", "soon"],
    );
    assert!(err.contains("not a duration"), "{err}");
    let err = cli_err(
        &home,
        &host,
        &["invite", "--account", "Alice", "--add-device", "owner"],
    );
    assert!(err.contains("not both"), "{err}");
    let err = cli_err(&home, &host, &["invite"]);
    assert!(
        err.contains("--account") && err.contains("--add-device"),
        "{err}"
    );
    let err = cli_err(&home, &host, &["invite", "--account", "   "]);
    assert!(err.contains("non-empty"), "{err}");
    let err = cli_err(
        &home,
        &host,
        &[
            "invite",
            "--account",
            "Alice",
            "--link-address",
            "0.0.0.0:6797",
        ],
    );
    assert!(err.contains("wildcard"), "{err}");

    // Nothing failed after creating an invitation.
    let ls = json_cli(&home, &host, &["ls", "--json"]);
    assert_eq!(ls["invitations"], json!([]));

    running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn status_policy_invite_ls_and_revoke_invite_through_the_binary() {
    let home = Home::new("cli");
    let running = running(&home).await;
    let host = running.local_addr.to_string();

    let status = cli_ok(&home, &host, &["status"]);
    assert!(status.contains("Policy: open"), "{status}");
    assert!(status.contains("Relay requires auth: false"), "{status}");
    assert!(
        status.contains("Current account: Owner (owner)"),
        "{status}"
    );
    assert!(status.contains("Role: owner"), "{status}");
    assert!(status.contains("daemon.read"), "{status}");
    let status_json = json_cli(&home, &host, &["status", "--json"]);
    assert_eq!(status_json["policy"]["mode"], "open");
    assert_eq!(status_json["policy"]["relayRequiresAuth"], false);
    assert_eq!(status_json["currentAccount"]["id"], "owner");
    assert_eq!(status_json["currentAccount"]["label"], "Owner");

    let enabled = cli_ok(&home, &host, &["enable"]);
    assert!(enabled.contains("Policy: protected"), "{enabled}");
    assert!(enabled.contains("Relay requires auth: true"), "{enabled}");
    assert!(enabled.contains("Enrolled credential: none"), "{enabled}");
    assert!(enabled.contains("Disconnected sessions: 0"), "{enabled}");
    let enabled_json = json_cli(&home, &host, &["enable", "--json"]);
    assert_eq!(enabled_json["policy"]["mode"], "protected");
    assert_eq!(enabled_json["policy"]["relayRequiresAuth"], true);
    assert!(enabled_json["enrolledCredentialId"].is_null());
    assert_eq!(enabled_json["disconnectedSessionCount"], 0);

    let disabled = cli_ok(&home, &host, &["disable"]);
    assert!(disabled.contains("Policy: open"), "{disabled}");
    // relayRequiresAuth is a one-way latch.
    assert!(disabled.contains("Relay requires auth: true"), "{disabled}");
    let disabled_json = json_cli(&home, &host, &["disable", "--json"]);
    assert_eq!(disabled_json["policy"]["mode"], "open");
    assert_eq!(disabled_json["policy"]["relayRequiresAuth"], true);

    let invited = cli_ok(
        &home,
        &host,
        &["invite", "--account", "Alice", "--expires", "2h"],
    );
    assert!(
        invited.contains("Target: new account \"Alice\""),
        "{invited}"
    );
    assert!(invited.contains("Expires: "), "{invited}");
    let invitation_id = line_value(&invited, "Invitation: ").trim().to_string();
    assert!(invitation_id.starts_with("inv_"), "{invited}");
    let token = line_value(&invited, "Token: ").trim().to_string();
    assert!(token.starts_with("paseo_inv_"), "{invited}");
    let link = line_value(&invited, "Link: ").trim();
    assert_eq!(link, format!("tcp://{host}?invite={token}"));

    let bob = json_cli(
        &home,
        &host,
        &[
            "invite",
            "--account",
            "Bob",
            "--expires",
            "1d",
            "--link-address",
            "[2001:db8::1]:7000",
            "--json",
        ],
    );
    assert_eq!(bob["invitation"]["targetKind"], "new_account");
    assert_eq!(bob["invitation"]["targetLabel"], "Bob");
    assert_eq!(
        bob["invitation"]["targetPermissions"]
            .as_array()
            .unwrap()
            .len(),
        9
    );
    let bob_id = bob["invitation"]["id"].as_str().unwrap();
    let bob_token = bob["token"].as_str().unwrap();
    assert_eq!(
        bob["link"],
        format!("tcp://[2001:db8::1]:7000?invite={bob_token}")
    );

    let listing = cli_ok(&home, &host, &["ls"]);
    assert!(listing.contains("Accounts: 1"), "{listing}");
    assert!(listing.contains("Owner (owner) [owner]"), "{listing}");
    assert!(listing.contains("devices: none"), "{listing}");
    assert!(listing.contains("Pending invitations: 2"), "{listing}");
    assert!(listing.contains(&invitation_id), "{listing}");
    assert!(listing.contains(bob_id), "{listing}");
    assert!(listing.contains("Alice"), "{listing}");
    let listing_json = json_cli(&home, &host, &["ls", "--json"]);
    assert_eq!(listing_json["accounts"].as_array().unwrap().len(), 1);
    let pending = listing_json["invitations"].as_array().unwrap();
    assert_eq!(pending.len(), 2);
    assert!(
        pending
            .iter()
            .any(|invite| invite["id"] == invitation_id.as_str())
    );
    assert!(pending.iter().any(|invite| invite["id"] == bob_id));

    let revoked = cli_ok(&home, &host, &["revoke", &invitation_id]);
    assert_eq!(
        revoked,
        format!("Invitation {invitation_id}: revoked = true\n")
    );
    let missing = cli_ok(&home, &host, &["revoke", "inv_missing"]);
    assert!(missing.contains("revoked = false"), "{missing}");
    let listing_json = json_cli(&home, &host, &["ls", "--json"]);
    assert_eq!(listing_json["invitations"].as_array().unwrap().len(), 1);

    let err = cli_err(&home, &host, &["revoke", "owner"]);
    assert!(err.contains("cannot_revoke_owner"), "{err}");
    assert!(
        err.contains("Built-in owner account cannot be revoked"),
        "{err}"
    );

    running.shutdown().await;
}

type Ws = WebSocketStream<MaybeTlsStream<TcpStream>>;

fn base_hello(client_id: &str) -> Value {
    json!({
        "type": "hello",
        "clientId": client_id,
        "clientType": "cli",
        "protocolVersion": 1,
        "appVersion": "access-cli-test",
        "capabilities": {},
    })
}

fn device_hello(device: &DeviceKeypair, invite: &str) -> Value {
    let mut hello = base_hello(&format!("cid_{}", uuid::Uuid::new_v4().simple()));
    hello["capabilities"] = json!({ capability::DEVICE_AUTH: true });
    hello["invite"] = invite.into();
    hello["device"] = json!({
        "alg": "ed25519",
        "publicKeyB64": device.public_key_b64(),
        "label": "CLI Test Device",
    });
    hello
}

async fn next_message(ws: &mut Ws) -> Message {
    timeout(WAIT, ws.next())
        .await
        .expect("frame in time")
        .expect("open")
        .expect("ok")
}

/// Sends a device+invite hello, answers the challenge, and returns the
/// server_info payload, keeping the socket open.
async fn admit_device(ws: &mut Ws, hello: Value, device: &DeviceKeypair) -> Value {
    ws.send(Message::text(hello.to_string()))
        .await
        .expect("send hello");
    let mut awaiting_proof = true;
    loop {
        match next_message(ws).await {
            Message::Text(text) => {
                let frame: Value = serde_json::from_str(text.as_str()).expect("json");
                if awaiting_proof && frame["type"] == "hello.challenge" {
                    let signature = device.sign_challenge(
                        frame["serverId"].as_str().expect("serverId"),
                        frame["daemonPublicKeyB64"]
                            .as_str()
                            .expect("daemonPublicKeyB64"),
                        frame["nonce"].as_str().expect("nonce"),
                    );
                    ws.send(Message::text(hello_proof(signature).to_string()))
                        .await
                        .expect("send proof");
                    awaiting_proof = false;
                    continue;
                }
                assert_ne!(frame["type"], "hello.rejected", "{frame}");
                if frame["message"]["payload"]["status"] == "server_info" {
                    return frame["message"]["payload"].clone();
                }
            }
            Message::Close(frame) => panic!("unexpected close during admission: {frame:?}"),
            _ => {}
        }
    }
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn invite_redemption_lists_account_and_device_then_revokes_credential_and_account() {
    let home = Home::new("redeem");
    let running = running(&home).await;
    let host = running.local_addr.to_string();

    let alice_invite = json_cli(
        &home,
        &host,
        &["invite", "--account", "Alice", "--expires", "1h", "--json"],
    );
    let alice_token = alice_invite["token"].as_str().unwrap().to_string();
    let owner_invite = json_cli(
        &home,
        &host,
        &[
            "invite",
            "--add-device",
            "owner",
            "--expires",
            "1h",
            "--json",
        ],
    );
    assert_eq!(owner_invite["invitation"]["targetKind"], "existing_account");
    assert_eq!(owner_invite["invitation"]["targetAccountId"], "owner");
    assert!(owner_invite["invitation"]["targetPermissions"].is_null());
    let owner_token = owner_invite["token"].as_str().unwrap().to_string();

    // Redeem the new-account invite as a real device.
    let alice_device = DeviceKeypair::generate().unwrap();
    let (mut alice_ws, _) = connect_async(running.url().as_str())
        .await
        .expect("upgrade");
    let alice_info = admit_device(
        &mut alice_ws,
        device_hello(&alice_device, &alice_token),
        &alice_device,
    )
    .await;
    let alice_account = alice_info["currentAccount"]["id"]
        .as_str()
        .expect("account id")
        .to_string();
    assert!(alice_account.starts_with("acc_"), "{alice_info}");
    assert_eq!(alice_info["currentAccount"]["label"], "Alice");
    let alice_credential = alice_info["currentCredentialId"]
        .as_str()
        .expect("credential id")
        .to_string();
    assert!(alice_credential.starts_with("cred_"));

    // Redeem the existing-account invite adds another owner device.
    let owner_device = DeviceKeypair::generate().unwrap();
    let (mut owner_ws, _) = connect_async(running.url().as_str())
        .await
        .expect("upgrade");
    let owner_info = admit_device(
        &mut owner_ws,
        device_hello(&owner_device, &owner_token),
        &owner_device,
    )
    .await;
    assert_eq!(owner_info["currentAccount"]["id"], "owner");
    let owner_credential = owner_info["currentCredentialId"]
        .as_str()
        .expect("credential id")
        .to_string();
    assert!(owner_credential.starts_with("cred_"));
    owner_ws.close(None).await.ok();

    let listing = cli_ok(&home, &host, &["ls"]);
    assert!(listing.contains("Alice"), "{listing}");
    assert!(listing.contains(&alice_account), "{listing}");
    assert!(listing.contains(&alice_credential), "{listing}");
    assert!(listing.contains(&owner_credential), "{listing}");
    assert!(listing.contains("Pending invitations: none"), "{listing}");
    let listing_json = json_cli(&home, &host, &["ls", "--json"]);
    let accounts = listing_json["accounts"].as_array().unwrap();
    let alice_entry = accounts
        .iter()
        .find(|account| account["id"] == alice_account.as_str())
        .expect("Alice account listed");
    assert_eq!(alice_entry["label"], "Alice");
    assert_eq!(alice_entry["credentials"][0]["id"], alice_credential);
    let owner_entry = accounts
        .iter()
        .find(|account| account["id"] == "owner")
        .unwrap();
    assert!(
        owner_entry["credentials"]
            .as_array()
            .unwrap()
            .iter()
            .any(|credential| credential["id"] == owner_credential.as_str())
    );

    let revoked = cli_ok(&home, &host, &["revoke", &alice_credential]);
    assert!(revoked.contains(&alice_credential), "{revoked}");
    assert!(revoked.contains("revoked = true"), "{revoked}");
    assert_eq!(
        close_of(&mut alice_ws).await,
        (4401, "Credential revoked".into())
    );
    let listing_json = json_cli(&home, &host, &["ls", "--json"]);
    let alice_entry = listing_json["accounts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|account| account["id"] == alice_account.as_str())
        .expect("Alice still listed after credential revoke");
    assert_eq!(alice_entry["credentials"], json!([]));

    let revoked = cli_ok(&home, &host, &["revoke", &alice_account]);
    assert!(revoked.contains("revoked = true"), "{revoked}");
    let listing_json = json_cli(&home, &host, &["ls", "--json"]);
    assert!(
        listing_json["accounts"]
            .as_array()
            .unwrap()
            .iter()
            .all(|account| account["id"] != alice_account.as_str())
    );
    let again = cli_ok(&home, &host, &["revoke", &alice_account]);
    assert!(again.contains("revoked = false"), "{again}");

    running.shutdown().await;
}

fn base_plain_hello() -> Value {
    base_hello("cid_plain")
}

async fn admit_plain(ws: &mut Ws) -> (Vec<Value>, Option<(u16, String)>) {
    ws.send(Message::text(base_plain_hello().to_string()))
        .await
        .expect("send hello");
    let mut frames = Vec::new();
    loop {
        match timeout(WAIT, ws.next()).await.expect("frame in time") {
            Some(Ok(Message::Text(text))) => {
                let frame: Value = serde_json::from_str(text.as_str()).expect("json");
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
        .expect("upgrade");
    ws
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn protected_mode_still_allows_loopback_and_rejects_direct_without_invite() {
    let home = Home::new("routes");
    let running = running(&home).await;
    let host = running.local_addr.to_string();
    let direct_ip = local_non_loopback_ip();

    cli_ok(&home, &host, &["enable"]);
    let status = cli_ok(&home, &host, &["status"]);
    assert!(status.contains("Policy: protected"), "{status}");

    // A fresh loopback connection without invite/credential is still owner.
    let (mut loopback, _) = connect_async(running.url().as_str())
        .await
        .expect("upgrade");
    let (frames, close) = admit_plain(&mut loopback).await;
    assert_eq!(close, None, "loopback close: {frames:?}");
    let info = frames
        .iter()
        .find(|frame| frame["message"]["payload"]["status"] == "server_info")
        .expect("server_info")["message"]["payload"]
        .clone();
    assert_eq!(info["currentAccount"]["id"], "owner");
    loopback.close(None).await.ok();

    // A direct connection from a non-loopback address is refused.
    let mut direct = connect_from(&running, direct_ip).await;
    let (frames, close) = admit_plain(&mut direct).await;
    let rejected = frames
        .iter()
        .find(|frame| frame["type"] == "hello.rejected")
        .expect("hello.rejected frame");
    assert_eq!(rejected["reason"], "auth_required", "{rejected}");
    assert_eq!(close, Some((4401, "Authentication required".into())));

    running.shutdown().await;
}
