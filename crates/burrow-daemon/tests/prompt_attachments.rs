//! Prompt images and file attachments round-trip through the wire, provider
//! providers, timeline replay and `file_explorer_request`.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use base64::{Engine, engine::general_purpose::STANDARD};
use burrow_daemon::{Config, Daemon, Running, start};
use burrow_protocol::file_transfer::{FileBeginMetadata, FileEncoding, FileTransferFrame};
use burrow_provider::controlled::ControlledProvider;
use futures_util::{SinkExt, StreamExt};
use paseo_client::{Client, ConnState, Event, EventReceiver};
use serde_json::{Value, json};
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

type Ws = WebSocketStream<MaybeTlsStream<TcpStream>>;
const WAIT: Duration = Duration::from_secs(10);
const MODIFIED_AT: &str = "2026-05-02T00:00:00.000Z";
const PNG: &[u8] = b"\x89PNG\r\n\x1a\nprompt-image";

struct Fixture {
    root: PathBuf,
    workspace: PathBuf,
    paseo_home: PathBuf,
    home: PathBuf,
}

impl Fixture {
    fn new(name: &str) -> Self {
        let root = std::env::temp_dir().join(format!(
            "burrow-prompt-attachments-{name}-{}",
            uuid::Uuid::new_v4().simple()
        ));
        let workspace = root.join("workspace");
        let paseo_home = root.join("paseo-home");
        let home = root.join("burrow-home");
        for dir in [&workspace, &paseo_home, &home] {
            std::fs::create_dir_all(dir).unwrap();
        }
        Self {
            root,
            workspace,
            paseo_home,
            home,
        }
    }

    fn config(&self) -> Config {
        let mut config = Config::ephemeral();
        config.home = Some(self.home.clone());
        config.paseo_home = Some(self.paseo_home.clone());
        config
    }

    async fn running(&self) -> (Running, burrow_provider::controlled::Sessions) {
        let daemon = Daemon::open(self.config()).unwrap();
        let (provider, sessions) = ControlledProvider::new("controlled");
        daemon.agents.register(Arc::new(provider));
        let running = start(daemon).await.unwrap();
        (running, sessions)
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

struct Harness {
    running: Running,
    client: Client,
    events: EventReceiver,
}

impl Harness {
    async fn connect(running: Running) -> Self {
        let client = Client::connect(paseo_client::Config::new(
            running.local_addr.to_string(),
            paseo_client::generate_client_id(),
        ));
        let events = client.events();
        timeout(WAIT, async {
            loop {
                if let Event::State(ConnState::Connected(_)) = events.recv().await.unwrap() {
                    return;
                }
            }
        })
        .await
        .expect("connected");
        Self {
            running,
            client,
            events,
        }
    }

    async fn request(&self, message: Value) -> Value {
        self.client.request(message).await.expect("request")
    }

    async fn until(&self, what: &str, matches: impl Fn(&Value) -> bool) -> Vec<Value> {
        let mut seen = Vec::new();
        timeout(WAIT, async {
            loop {
                if let Event::Message(message) = self.events.recv().await.unwrap() {
                    let hit = matches(&message);
                    seen.push(message);
                    if hit {
                        return;
                    }
                }
            }
        })
        .await
        .unwrap_or_else(|_| panic!("no {what} within {WAIT:?}; saw {seen:#?}"));
        seen
    }

    async fn stop(self) {
        drop(self.client);
        self.running.shutdown().await;
    }
}

async fn upload_bytes(running: &Running, file_name: &str, mime: &str, data: &[u8]) -> Value {
    let url = running.url();
    let (mut ws, _) = connect_async(url.as_str()).await.expect("connect raw");
    let hello = json!({
        "type": "hello", "clientId": format!("cid_upload_{}", uuid::Uuid::new_v4()),
        "clientType": "mobile", "protocolVersion": 1, "appVersion": "prompt-attachments-test",
    });
    ws.send(Message::text(hello.to_string())).await.unwrap();
    let _server_info = next_text(&mut ws).await;

    let request_id = uuid::Uuid::new_v4().to_string();
    let request = json!({
        "type": "session",
        "message": {
            "type": "file.upload.request", "requestId": request_id,
            "fileName": file_name, "mimeType": mime,
            "size": data.len(), "modifiedAt": MODIFIED_AT,
        },
    });
    ws.send(Message::text(request.to_string())).await.unwrap();
    let begin = FileTransferFrame::Begin {
        request_id: request_id.clone(),
        metadata: FileBeginMetadata {
            mime: mime.into(),
            size: data.len() as u64,
            encoding: FileEncoding::Binary,
            modified_at: MODIFIED_AT.into(),
            revision: None,
            file_name: Some(file_name.into()),
        },
    }
    .encode()
    .unwrap();
    ws.send(Message::binary(begin)).await.unwrap();
    if !data.is_empty() {
        let chunk = FileTransferFrame::Chunk {
            request_id: request_id.clone(),
            payload: data.to_vec(),
        }
        .encode()
        .unwrap();
        ws.send(Message::binary(chunk)).await.unwrap();
    }
    let end = FileTransferFrame::End {
        request_id: request_id.clone(),
    }
    .encode()
    .unwrap();
    ws.send(Message::binary(end)).await.unwrap();
    loop {
        let message = next_text(&mut ws).await;
        if message["type"] == "session"
            && message["message"]["type"] == "file.upload.response"
            && message["message"]["payload"]["requestId"] == request_id.as_str()
        {
            let payload = message["message"]["payload"].clone();
            assert!(payload["file"].is_object(), "{payload}");
            return payload["file"].clone();
        }
    }
}

async fn next_text(ws: &mut Ws) -> Value {
    loop {
        let frame = timeout(WAIT, ws.next())
            .await
            .expect("frame in time")
            .expect("open")
            .expect("ok");
        if let Message::Text(text) = frame {
            return serde_json::from_str(text.as_str()).expect("json");
        }
    }
}

fn timeline_rows(page: &Value) -> Vec<Value> {
    page["entries"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|entry| {
            let item = entry.get("item")?;
            (item["type"] == "user_message").then(|| item.clone())
        })
        .collect()
}

fn assert_uploaded_image(item: &Value, expected: &[u8]) {
    let images = item["images"].as_array().expect("images array");
    assert_eq!(images.len(), 1, "{item}");
    let image = &images[0];
    let path = image["path"].as_str().expect("path");
    assert!(Path::new(path).is_absolute(), "{image}");
    assert_eq!(image["mimeType"], "image/png", "{image}");
    assert_eq!(image["fileName"], "image.png", "{image}");
    assert_eq!(image["size"], expected.len(), "{image}");
    assert!(
        image["id"]
            .as_str()
            .is_some_and(|id| id.starts_with("upload_")),
        "{image}"
    );
    assert_eq!(std::fs::read(path).unwrap(), expected);
}

fn assert_uploaded_file_attachment(item: &Value, uploaded: &Value) {
    let attachments = item["attachments"].as_array().expect("attachments array");
    assert_eq!(attachments.len(), 1, "{item}");
    assert_eq!(
        attachments[0]["type"], "uploaded_file",
        "{}",
        attachments[0]
    );
    assert_eq!(attachments[0]["id"], uploaded["id"]);
    assert_eq!(attachments[0]["fileName"], uploaded["fileName"]);
    assert_eq!(attachments[0]["path"], uploaded["path"]);
}

async fn read_image_via_explorer(h: &Harness, item: &Value, expected: &[u8]) {
    let path = PathBuf::from(item["images"][0]["path"].as_str().unwrap());
    let cwd = path.parent().unwrap().to_string_lossy().into_owned();
    let name = path.file_name().unwrap().to_string_lossy().into_owned();
    let reply = h
        .request(json!({
            "type": "file_explorer_request", "requestId": "read-image",
            "cwd": cwd, "path": name, "mode": "file",
            "acceptBinary": false, "maxBytes": 8 * 1024 * 1024,
        }))
        .await;
    assert_eq!(reply["error"], Value::Null, "{reply}");
    assert_eq!(reply["file"]["kind"], "image", "{reply}");
    assert_eq!(reply["file"]["encoding"], "base64", "{reply}");
    assert_eq!(reply["file"]["mimeType"], "image/png", "{reply}");
    assert_eq!(
        reply["file"]["content"],
        STANDARD.encode(expected),
        "{reply}"
    );
}

fn upload_attachment(file: &Value) -> Value {
    // What the native client sends after file.upload: payload.file.
    json!({
        "type": "uploaded_file",
        "id": file["id"],
        "fileName": file["fileName"],
        "mimeType": file["mimeType"],
        "size": file["size"],
        "path": file["path"],
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn send_image_and_file_attachments_round_trip_and_survive_restart() {
    let fixture = Fixture::new("send");
    let (running, mut sessions) = fixture.running().await;
    let h = Harness::connect(running).await;
    let created = h
        .request(json!({
            "type": "agent.create.request", "labels": {},
            "config": {"provider": "controlled", "cwd": fixture.workspace.to_string_lossy()},
        }))
        .await;
    let agent = created["agent"]["id"].as_str().unwrap().to_string();
    h.request(json!({
        "type": "agent.timeline.set_subscription.request", "agentIds": [agent],
    }))
    .await;

    let file_bytes = b"file attachment contents\n";
    let uploaded = upload_bytes(&h.running, "report.txt", "text/plain", file_bytes).await;
    let message_id = "msg_attachment_roundtrip";
    let send = h.request(json!({
        "type": "send_agent_message_request",
        "agentId": agent, "text": "look at this",
        "messageId": message_id,
        "images": [{"data": STANDARD.encode(PNG), "mimeType": "image/png"}],
        "attachments": [upload_attachment(&uploaded)],
    }));
    let (reply, prompt) = tokio::join!(send, async {
        let mut cli = sessions.next().await;
        let prompt = cli.prompt().await;
        cli.started(&prompt.turn_id);
        cli.complete(&prompt.turn_id);
        prompt
    });
    assert_eq!(reply["accepted"], true, "{reply}");
    assert_eq!(prompt.images.len(), 1, "{prompt:?}");
    assert_eq!(STANDARD.decode(prompt.images[0].data.trim()).unwrap(), PNG);
    assert_eq!(prompt.images[0].mime_type, "image/png");
    assert_eq!(
        prompt.text,
        format!(
            "look at this\n\nUploaded file: report.txt\nPath: {}\nMIME: text/plain\nSize: {} bytes",
            uploaded["path"].as_str().unwrap(),
            file_bytes.len()
        ),
        "{prompt:?}"
    );

    let events = h
        .until("live user_message", |message| {
            message["type"] == "agent_stream"
                && message["payload"]["event"]["type"] == "timeline"
                && message["payload"]["event"]["item"]["type"] == "user_message"
                && message["payload"]["event"]["item"]["messageId"] == message_id
        })
        .await;
    let live = events
        .iter()
        .find(|message| {
            message["type"] == "agent_stream"
                && message["payload"]["event"]["item"]["messageId"] == message_id
        })
        .unwrap();
    assert_uploaded_image(&live["payload"]["event"]["item"], PNG);
    assert_uploaded_file_attachment(&live["payload"]["event"]["item"], &uploaded);

    let page = h
        .request(json!({
            "type": "fetch_agent_timeline_request", "agentId": agent,
            "direction": "tail", "limit": 40, "projection": "canonical",
        }))
        .await;
    let rows = timeline_rows(&page);
    let row = rows
        .iter()
        .find(|item| item["messageId"] == message_id)
        .expect("stored user message");
    assert_eq!(row["text"], "look at this", "{row}");
    assert_uploaded_image(row, PNG);
    assert_uploaded_file_attachment(row, &uploaded);
    read_image_via_explorer(&h, row, PNG).await;

    // History replay after a daemon restart keeps the same image metadata
    // and the file remains readable at the emitted path.
    h.stop().await;
    let (running, _sessions) = fixture.running().await;
    let h = Harness::connect(running).await;
    let page = h
        .request(json!({
            "type": "fetch_agent_timeline_request", "agentId": agent,
            "direction": "tail", "limit": 40, "projection": "canonical",
        }))
        .await;
    let rows = timeline_rows(&page);
    let row = rows
        .iter()
        .find(|item| item["messageId"] == message_id)
        .expect("restored user message");
    assert_uploaded_image(row, PNG);
    assert_uploaded_file_attachment(row, &uploaded);
    read_image_via_explorer(&h, row, PNG).await;
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agent_create_forwards_images_and_file_attachments() {
    let fixture = Fixture::new("create");
    let (running, mut sessions) = fixture.running().await;
    let h = Harness::connect(running).await;
    let uploaded = upload_bytes(&h.running, "notes.txt", "text/plain", b"create notes").await;
    let message_id = "msg_create_attachments";
    let creating = h.request(json!({
        "type": "agent.create.request", "labels": {},
        "config": {"provider": "controlled", "cwd": fixture.workspace.to_string_lossy()},
        "initialPrompt": "create with these",
        "clientMessageId": message_id,
        "images": [{"data": STANDARD.encode(PNG), "mimeType": "image/png"}],
        "attachments": [upload_attachment(&uploaded)],
    }));
    let (reply, prompt) = tokio::join!(creating, async {
        let mut cli = sessions.next().await;
        let prompt = cli.prompt().await;
        cli.started(&prompt.turn_id);
        cli.complete(&prompt.turn_id);
        prompt
    });
    assert!(reply["error"].is_null(), "{reply}");
    let agent = reply["agent"]["id"].as_str().unwrap().to_string();
    assert_eq!(prompt.images.len(), 1, "{prompt:?}");
    assert!(
        prompt.text.contains("Uploaded file: notes.txt"),
        "{prompt:?}"
    );

    let page = h
        .request(json!({
            "type": "fetch_agent_timeline_request", "agentId": agent,
            "direction": "tail", "limit": 40, "projection": "canonical",
        }))
        .await;
    let row = timeline_rows(&page)
        .into_iter()
        .find(|item| item["messageId"] == message_id)
        .expect("created agent first user message");
    assert_uploaded_image(&row, PNG);
    assert_uploaded_file_attachment(&row, &uploaded);
    read_image_via_explorer(&h, &row, PNG).await;
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn workspace_initial_agent_forwards_and_persists_attachments() {
    let fixture = Fixture::new("workspace");
    let (running, mut sessions) = fixture.running().await;
    let h = Harness::connect(running).await;
    let uploaded = upload_bytes(
        &h.running,
        "workspace.txt",
        "text/plain",
        b"workspace attachment",
    )
    .await;
    let message_id = "msg_workspace_attachments";
    let creating = h.request(json!({
        "type": "workspace.create.request",
        "idempotencyKey": "ws-attachments",
        "source": {"kind": "directory", "path": fixture.workspace.to_string_lossy()},
        "agent": {
            "config": {"provider": "controlled", "cwd": fixture.workspace.to_string_lossy()},
            "labels": {},
            "initialPrompt": "workspace prompt",
            "clientMessageId": message_id,
            "images": [{"data": STANDARD.encode(PNG), "mimeType": "image/png"}],
            "attachments": [
                upload_attachment(&uploaded),
                {
                    "type": "text",
                    "mimeType": "text/plain",
                    "title": "Context",
                    "text": "extra context",
                },
            ],
        },
    }));
    let (reply, prompt) = tokio::join!(creating, async {
        let mut cli = sessions.next().await;
        let prompt = cli.prompt().await;
        cli.started(&prompt.turn_id);
        cli.complete(&prompt.turn_id);
        prompt
    });
    assert_eq!(reply["error"], Value::Null, "{reply}");
    let agent = reply["agent"]["id"].as_str().unwrap().to_string();
    assert_eq!(prompt.images.len(), 1, "{prompt:?}");
    assert!(prompt.text.contains("workspace prompt"), "{prompt:?}");
    assert!(prompt.text.contains("extra context"), "{prompt:?}");
    assert!(
        prompt.text.contains("Uploaded file: workspace.txt"),
        "{prompt:?}"
    );

    let page = h
        .request(json!({
            "type": "fetch_agent_timeline_request", "agentId": agent,
            "direction": "tail", "limit": 40, "projection": "canonical",
        }))
        .await;
    let row = timeline_rows(&page)
        .into_iter()
        .find(|item| item["messageId"] == message_id)
        .expect("workspace initial agent first user message");
    assert_uploaded_image(&row, PNG);
    let attachments = row["attachments"].as_array().expect("attachments");
    assert_eq!(attachments.len(), 2, "{row}");
    assert_eq!(attachments[0]["type"], "uploaded_file", "{row}");
    assert_eq!(attachments[1]["type"], "text", "{row}");
    assert_eq!(attachments[1]["text"], "extra context", "{row}");
    read_image_via_explorer(&h, &row, PNG).await;
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn uploaded_image_attachment_becomes_vision_input_with_paseo_metadata() {
    let fixture = Fixture::new("uploaded-image");
    let (running, mut sessions) = fixture.running().await;
    let h = Harness::connect(running).await;
    let created = h
        .request(json!({
            "type": "agent.create.request", "labels": {},
            "config": {"provider": "controlled", "cwd": fixture.workspace.to_string_lossy()},
        }))
        .await;
    let agent = created["agent"]["id"].as_str().unwrap().to_string();
    let image_upload = upload_bytes(&h.running, "shot.png", "image/png", PNG).await;
    let file_upload = upload_bytes(&h.running, "notes.txt", "text/plain", b"notes").await;
    let mut image_attachment = upload_attachment(&image_upload);
    image_attachment["role"] = "image".into();
    let message_id = "msg_uploaded_image";
    let send = h.request(json!({
        "type": "send_agent_message_request", "agentId": agent, "text": "see attached",
        "messageId": message_id,
        "attachments": [image_attachment, upload_attachment(&file_upload)],
    }));
    let (reply, prompt) = tokio::join!(send, async {
        let mut cli = sessions.next().await;
        let prompt = cli.prompt().await;
        cli.started(&prompt.turn_id);
        cli.complete(&prompt.turn_id);
        prompt
    });
    assert_eq!(reply["accepted"], true, "{reply}");
    assert_eq!(prompt.images.len(), 1, "{prompt:?}");
    assert_eq!(STANDARD.decode(prompt.images[0].data.trim()).unwrap(), PNG);
    assert!(
        prompt.text.contains("Uploaded file: notes.txt"),
        "{prompt:?}"
    );

    let page = h
        .request(json!({
            "type": "fetch_agent_timeline_request", "agentId": agent,
            "direction": "tail", "limit": 40, "projection": "canonical",
        }))
        .await;
    let row = timeline_rows(&page)
        .into_iter()
        .find(|item| item["messageId"] == message_id)
        .expect("user message");
    let images = row["images"].as_array().expect("images");
    assert_eq!(images.len(), 1, "{row}");
    assert_eq!(images[0]["id"], image_upload["id"], "{row}");
    assert_eq!(images[0]["fileName"], "shot.png", "{row}");
    assert_eq!(images[0]["mimeType"], "image/png", "{row}");
    assert_eq!(images[0]["size"], PNG.len(), "{row}");
    let path = images[0]["path"].as_str().unwrap();
    assert!(Path::new(path).is_absolute(), "{row}");
    assert_eq!(std::fs::read(path).unwrap(), PNG);
    assert_eq!(row["attachments"].as_array().unwrap().len(), 1, "{row}");
    assert_eq!(row["attachments"][0]["fileName"], "notes.txt", "{row}");
    read_image_via_explorer(&h, &row, PNG).await;
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queued_attachments_survive_restart_and_reach_the_provider() {
    let fixture = Fixture::new("queue-restart");
    let (running, mut sessions) = fixture.running().await;
    let h = Harness::connect(running).await;
    let created = h
        .request(json!({
            "type": "agent.create.request", "labels": {},
            "config": {"provider": "controlled", "cwd": fixture.workspace.to_string_lossy()},
        }))
        .await;
    let agent = created["agent"]["id"].as_str().unwrap().to_string();
    let first = h.request(json!({
        "type": "send_agent_message_request", "agentId": agent, "text": "hold the turn",
        "messageId": "msg-hold", "activeTurnBehavior": "interrupt",
    }));
    let (reply, mut first_cli) = tokio::join!(first, async { sessions.next().await });
    assert_eq!(reply["accepted"], true, "{reply}");
    let first_prompt = first_cli.prompt().await;
    first_cli.started(&first_prompt.turn_id);

    let uploaded = upload_bytes(&h.running, "queued.txt", "text/plain", b"queued file").await;
    let queued = h
        .request(json!({
            "type": "send_agent_message_request", "agentId": agent, "text": "queued message",
            "messageId": "msg-queued", "activeTurnBehavior": "queue",
            "images": [{"data": STANDARD.encode(PNG), "mimeType": "image/png"}],
            "attachments": [upload_attachment(&uploaded)],
        }))
        .await;
    assert_eq!(queued["accepted"], true, "{queued}");
    h.stop().await;
    drop(first_cli);

    let (running, mut sessions) = fixture.running().await;
    let mut cli = sessions.next().await;
    let prompt = cli.prompt().await;
    assert_eq!(
        prompt.text,
        format!(
            "queued message\n\nUploaded file: queued.txt\nPath: {}\nMIME: text/plain\nSize: {} bytes",
            uploaded["path"].as_str().unwrap(),
            "queued file".len()
        ),
        "{prompt:?}"
    );
    assert_eq!(prompt.images.len(), 1, "{prompt:?}");
    assert_eq!(STANDARD.decode(prompt.images[0].data.trim()).unwrap(), PNG);
    cli.started(&prompt.turn_id);
    cli.complete(&prompt.turn_id);
    let h = Harness::connect(running).await;
    let page = h
        .request(json!({
            "type": "fetch_agent_timeline_request", "agentId": agent,
            "direction": "tail", "limit": 40, "projection": "canonical",
        }))
        .await;
    let row = timeline_rows(&page)
        .into_iter()
        .find(|item| item["messageId"] == "msg-queued")
        .expect("queued message row");
    assert_uploaded_image(&row, PNG);
    assert_uploaded_file_attachment(&row, &uploaded);
    h.stop().await;
}
