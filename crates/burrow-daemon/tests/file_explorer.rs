//! `file_explorer_request`: listing, inline/streaming reads, path containment
//! and the Paseo daemon-state guard, exercised over the wire with a bare
//! WebSocket client.

use std::path::{Path, PathBuf};
use std::time::{Duration, UNIX_EPOCH};

use base64::{Engine, engine::general_purpose::STANDARD};
use burrow_daemon::{Config, Daemon, Running, start};
use burrow_protocol::file_transfer::{
    FileEncoding, FileTransferFrame, OUTBOUND_CHUNK_BYTES, decode_file_transfer_frame,
};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::net::TcpStream;
use tokio::time::{Instant, sleep, timeout};
use tokio_tungstenite::tungstenite::{Error, Message};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

type Ws = WebSocketStream<MaybeTlsStream<TcpStream>>;
const WAIT: Duration = Duration::from_secs(15);

struct Fixture {
    root: PathBuf,
    workspace: PathBuf,
    paseo_home: PathBuf,
}

impl Fixture {
    fn new(name: &str) -> Self {
        let root = std::env::temp_dir().join(format!(
            "burrow-file-explorer-{name}-{}",
            uuid::Uuid::new_v4().simple()
        ));
        let workspace = root.join("workspace");
        let paseo_home = root.join("paseo-home");
        std::fs::create_dir_all(&workspace).unwrap();
        std::fs::create_dir_all(&paseo_home).unwrap();
        Self {
            root,
            workspace,
            paseo_home,
        }
    }

    fn path(&self, path: &Path) -> String {
        path.to_string_lossy().into_owned()
    }

    async fn running(&self) -> Running {
        let mut config = Config::ephemeral();
        config.paseo_home = Some(self.paseo_home.clone());
        start(Daemon::new(config)).await.expect("start")
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

async fn connect(running: &Running) -> Ws {
    let url = running.url();
    let deadline = Instant::now() + Duration::from_secs(2);
    let mut pause = Duration::from_millis(10);
    loop {
        match connect_async(url.as_str()).await {
            Ok((ws, _)) => return ws,
            Err(Error::Io(_)) if Instant::now() < deadline => {
                sleep(pause).await;
                pause = (pause * 2).min(Duration::from_millis(200));
            }
            Err(error) => panic!("connect {url}: {error}"),
        }
    }
}

async fn send_json(ws: &mut Ws, frame: Value) {
    ws.send(Message::text(frame.to_string()))
        .await
        .expect("send");
}

async fn next_raw(ws: &mut Ws) -> Message {
    loop {
        let frame = timeout(WAIT, ws.next())
            .await
            .expect("frame in time")
            .expect("open")
            .expect("ok");
        match frame {
            Message::Text(_) | Message::Binary(_) => return frame,
            Message::Close(frame) => panic!("closed: {frame:?}"),
            _ => {}
        }
    }
}

async fn next_json(ws: &mut Ws) -> Value {
    match next_raw(ws).await {
        Message::Text(text) => serde_json::from_str(text.as_str()).expect("json"),
        Message::Binary(bytes) => panic!("expected text frame, got {} bytes", bytes.len()),
        _ => unreachable!(),
    }
}

async fn admitted(fixture: &Fixture) -> (Running, Ws) {
    let running = fixture.running().await;
    let mut ws = connect(&running).await;
    send_json(
        &mut ws,
        json!({
            "type": "hello", "clientId": "cid_file_explorer_test", "clientType": "mobile",
            "protocolVersion": 1, "appVersion": "file-explorer-test",
            "capabilities": {"hello_rejection": true},
        }),
    )
    .await;
    let info = next_json(&mut ws).await;
    assert_eq!(info["message"]["payload"]["status"], "server_info");
    (running, ws)
}

fn request(
    request_id: &str,
    cwd: &str,
    path: &str,
    mode: &str,
    accept_binary: Option<bool>,
    max_bytes: Option<u64>,
    if_revision: Option<&str>,
) -> Value {
    let mut message = json!({
        "type": "file_explorer_request",
        "requestId": request_id,
        "cwd": cwd,
        "path": path,
        "mode": mode,
    });
    if let Some(accept) = accept_binary {
        message["acceptBinary"] = accept.into();
    }
    if let Some(max) = max_bytes {
        message["maxBytes"] = max.into();
    }
    if let Some(revision) = if_revision {
        message["ifRevision"] = revision.into();
    }
    json!({"type": "session", "message": message})
}

async fn explorer(ws: &mut Ws, message: Value) -> Value {
    send_json(ws, message).await;
    let frame = next_json(ws).await;
    assert_eq!(frame["type"], "session");
    assert_eq!(frame["message"]["type"], "file_explorer_response");
    frame["message"].clone()
}

async fn list(ws: &mut Ws, id: &str, cwd: &str, path: &str) -> Value {
    explorer(ws, request(id, cwd, path, "list", None, None, None)).await
}

async fn read_inline(
    ws: &mut Ws,
    id: &str,
    cwd: &str,
    path: &str,
    max_bytes: Option<u64>,
    if_revision: Option<&str>,
) -> Value {
    explorer(
        ws,
        request(id, cwd, path, "file", None, max_bytes, if_revision),
    )
    .await
}

fn set_mtime(path: &Path, seconds: u64) {
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .unwrap();
    let time = UNIX_EPOCH + Duration::from_secs(seconds);
    file.set_times(std::fs::FileTimes::new().set_modified(time))
        .unwrap();
}

fn png() -> Vec<u8> {
    b"\x89PNG\r\n\x1a\nfake-png-body".to_vec()
}

#[tokio::test]
async fn lists_root_nested_sorts_and_drops_escaping_or_dangling_entries() {
    let fixture = Fixture::new("list");
    let cwd = fixture.path(&fixture.workspace);
    std::fs::write(fixture.workspace.join("alpha.txt"), "alpha").unwrap();
    std::fs::write(fixture.workspace.join("beta.txt"), "beta!").unwrap();
    std::fs::create_dir(fixture.workspace.join("dir")).unwrap();
    std::fs::write(fixture.workspace.join("dir/nested.txt"), "nested").unwrap();
    let outside_dir = fixture.root.join("outside");
    std::fs::create_dir_all(&outside_dir).unwrap();
    std::fs::write(outside_dir.join("secret.txt"), "secret").unwrap();
    std::fs::write(fixture.root.join("outside.txt"), "outside").unwrap();
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink("alpha.txt", fixture.workspace.join("link.txt")).unwrap();
        std::os::unix::fs::symlink("dir", fixture.workspace.join("dirlink")).unwrap();
        std::os::unix::fs::symlink(
            fixture.root.join("outside.txt"),
            fixture.workspace.join("escape.txt"),
        )
        .unwrap();
        std::os::unix::fs::symlink(&outside_dir, fixture.workspace.join("escape-dir")).unwrap();
        std::os::unix::fs::symlink("missing.txt", fixture.workspace.join("dangling.txt")).unwrap();
    }

    let (running, mut ws) = admitted(&fixture).await;
    let response = list(&mut ws, "list-root", &cwd, ".").await;
    let payload = &response["payload"];
    assert_eq!(
        payload,
        &json!({
            "cwd": cwd,
            "path": ".",
            "mode": "list",
            "directory": {
                "path": ".",
                "entries": payload["directory"]["entries"],
            },
            "file": null,
            "error": null,
            "requestId": "list-root",
        })
    );
    let entries = payload["directory"]["entries"].as_array().unwrap();
    let names: Vec<&str> = entries
        .iter()
        .map(|entry| entry["name"].as_str().unwrap())
        .collect();
    assert!(names.contains(&"alpha.txt"), "{names:?}");
    assert!(names.contains(&"beta.txt"), "{names:?}");
    assert!(names.contains(&"dir"), "{names:?}");
    assert!(!names.contains(&"escape.txt"), "{names:?}");
    assert!(!names.contains(&"escape-dir"), "{names:?}");
    assert!(!names.contains(&"dangling.txt"), "{names:?}");
    let entry = |name: &str| entries.iter().find(|e| e["name"] == name).cloned().unwrap();
    assert_eq!(
        entry("alpha.txt"),
        json!({
            "name": "alpha.txt", "path": "alpha.txt", "kind": "file",
            "size": 5, "modifiedAt": entry("alpha.txt")["modifiedAt"],
        })
    );
    assert_eq!(entry("dir")["path"], "dir");
    assert_eq!(entry("dir")["kind"], "directory");
    #[cfg(unix)]
    {
        let link = entry("link.txt");
        assert_eq!(link["path"], "link.txt");
        assert_eq!(link["kind"], "file");
        assert_eq!(link["size"], 5, "metadata follows the symlink target");
        let dirlink = entry("dirlink");
        assert_eq!(dirlink["path"], "dirlink");
        assert_eq!(dirlink["kind"], "directory");
    }

    let nested = list(&mut ws, "list-dir", &cwd, "dir").await;
    assert_eq!(nested["payload"]["path"], "dir");
    assert_eq!(nested["payload"]["directory"]["path"], "dir");
    assert_eq!(
        nested["payload"]["directory"]["entries"][0],
        json!({
            "name": "nested.txt", "path": "dir/nested.txt", "kind": "file",
            "size": 6, "modifiedAt": nested["payload"]["directory"]["entries"][0]["modifiedAt"],
        })
    );
    #[cfg(unix)]
    {
        let via_link = list(&mut ws, "list-link", &cwd, "dirlink").await;
        assert_eq!(via_link["payload"]["path"], "dirlink");
        assert_eq!(
            via_link["payload"]["directory"]["entries"][0]["path"],
            "dirlink/nested.txt"
        );

        let escaped = list(&mut ws, "list-escape", &cwd, "escape-dir").await;
        assert_eq!(
            escaped["payload"]["error"],
            "Access outside of workspace is not allowed"
        );
        assert!(escaped["payload"]["directory"].is_null());
    }

    let missing = list(&mut ws, "list-missing", &cwd, "gone").await;
    assert!(
        missing["payload"]["error"]
            .as_str()
            .unwrap()
            .starts_with("ENOENT:")
    );
    let file_list = list(&mut ws, "list-file", &cwd, "alpha.txt").await;
    assert_eq!(
        file_list["payload"]["error"],
        "Requested path is not a directory"
    );

    for path in ["../outside.txt", "~/burrow-definitely-not-in-workspace"] {
        let escaped = read_inline(&mut ws, "escape", &cwd, path, None, None).await;
        assert_eq!(
            escaped["payload"]["error"], "Access outside of workspace is not allowed",
            "{path}"
        );
    }
    #[cfg(unix)]
    {
        let escaped = read_inline(&mut ws, "escape-link", &cwd, "escape.txt", None, None).await;
        assert_eq!(
            escaped["payload"]["error"],
            "Access outside of workspace is not allowed"
        );
    }

    running.shutdown().await;
}

#[tokio::test]
async fn list_sorts_by_modified_at_descending_then_name() {
    let fixture = Fixture::new("sort");
    let cwd = fixture.path(&fixture.workspace);
    for name in ["a.txt", "b.txt", "c.txt"] {
        std::fs::write(fixture.workspace.join(name), name).unwrap();
    }
    set_mtime(&fixture.workspace.join("a.txt"), 1_700_000_000);
    set_mtime(&fixture.workspace.join("b.txt"), 1_700_000_010);
    set_mtime(&fixture.workspace.join("c.txt"), 1_700_000_010);

    let (running, mut ws) = admitted(&fixture).await;
    let response = list(&mut ws, "sort", &cwd, ".").await;
    let names: Vec<&str> = response["payload"]["directory"]["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["b.txt", "c.txt", "a.txt"]);
    running.shutdown().await;
}

#[tokio::test]
async fn inline_file_reads_text_image_binary_and_errors() {
    let fixture = Fixture::new("inline");
    let cwd = fixture.path(&fixture.workspace);
    std::fs::write(fixture.workspace.join("note.txt"), "hello\n").unwrap();
    std::fs::write(fixture.workspace.join("note.json"), "{\"a\":1}").unwrap();
    std::fs::write(fixture.workspace.join("pic.png"), png()).unwrap();
    std::fs::write(fixture.workspace.join("doc.pdf"), "pdf body").unwrap();
    std::fs::write(fixture.workspace.join("raw.bin"), [0u8, 1, 2, 3]).unwrap();
    std::fs::write(fixture.workspace.join("weird.dat"), [0xffu8, 0xfe]).unwrap();
    std::fs::write(fixture.workspace.join("big.txt"), "123456").unwrap();

    let (running, mut ws) = admitted(&fixture).await;
    let text = read_inline(&mut ws, "text", &cwd, "note.txt", None, None).await;
    let payload = &text["payload"];
    assert_eq!(payload["cwd"], cwd.as_str());
    assert_eq!(payload["path"], "note.txt");
    assert_eq!(payload["mode"], "file");
    assert!(payload["directory"].is_null());
    assert!(payload["error"].is_null());
    assert_eq!(payload["requestId"], "text");
    let file = &payload["file"];
    assert_eq!(file["path"], "note.txt");
    assert_eq!(file["kind"], "text");
    assert_eq!(file["encoding"], "utf-8");
    assert_eq!(file["content"], "hello\n");
    assert_eq!(file["mimeType"], "text/plain");
    assert_eq!(file["size"], 6);
    let revision = file["revision"].as_str().unwrap();
    let parts: Vec<&str> = revision.split(':').collect();
    assert_eq!(parts.len(), 4, "{revision}");
    assert_eq!(parts[2], "6");
    assert!(file["modifiedAt"].as_str().unwrap().ends_with('Z'));

    let json_file = read_inline(&mut ws, "json", &cwd, "note.json", None, None).await;
    assert_eq!(json_file["payload"]["file"]["mimeType"], "application/json");
    assert_eq!(json_file["payload"]["file"]["kind"], "text");

    let image = read_inline(&mut ws, "image", &cwd, "pic.png", None, None).await;
    let image_file = &image["payload"]["file"];
    assert_eq!(image_file["kind"], "image");
    assert_eq!(image_file["encoding"], "base64");
    assert_eq!(image_file["mimeType"], "image/png");
    assert_eq!(image_file["content"], STANDARD.encode(png()).as_str());

    let binary = read_inline(&mut ws, "binary", &cwd, "raw.bin", None, None).await;
    let binary_file = &binary["payload"]["file"];
    assert_eq!(binary_file["kind"], "binary");
    assert_eq!(binary_file["encoding"], "none");
    assert_eq!(binary_file["mimeType"], "application/octet-stream");
    assert!(binary_file.get("content").is_none(), "{binary_file}");

    let pdf = read_inline(&mut ws, "pdf", &cwd, "doc.pdf", None, None).await;
    assert_eq!(pdf["payload"]["file"]["kind"], "binary");
    assert_eq!(pdf["payload"]["file"]["mimeType"], "application/pdf");
    assert_eq!(pdf["payload"]["file"]["encoding"], "none");

    let weird = read_inline(&mut ws, "weird", &cwd, "weird.dat", None, None).await;
    assert_eq!(weird["payload"]["file"]["kind"], "binary");
    assert_eq!(
        weird["payload"]["file"]["mimeType"],
        "application/octet-stream"
    );

    let missing_path = fixture.workspace.join("missing.txt");
    let missing = read_inline(&mut ws, "missing", &cwd, "missing.txt", None, None).await;
    assert_eq!(
        missing["payload"],
        json!({
            "cwd": cwd,
            "path": "missing.txt",
            "mode": "file",
            "directory": null,
            "file": null,
            "error": format!("ENOENT: no such file or directory, open '{}'", missing_path.display()),
            "requestId": "missing",
        })
    );

    let too_large = read_inline(&mut ws, "too-large", &cwd, "big.txt", Some(5), None).await;
    assert_eq!(
        too_large["payload"]["error"],
        "File is too large to display"
    );
    assert!(too_large["payload"]["file"].is_null());
    assert!(too_large["payload"]["directory"].is_null());
    let at_boundary = read_inline(&mut ws, "boundary", &cwd, "big.txt", Some(6), None).await;
    assert_eq!(at_boundary["payload"]["error"], Value::Null);
    assert_eq!(at_boundary["payload"]["file"]["content"], "123456");

    let empty_cwd = explorer(
        &mut ws,
        request("no-cwd", "   ", ".", "list", None, None, None),
    )
    .await;
    assert_eq!(empty_cwd["payload"]["error"], "cwd is required");
    assert_eq!(empty_cwd["payload"]["cwd"], "   ");

    running.shutdown().await;
}

#[tokio::test]
async fn if_revision_returns_not_modified_and_stale_revision_rereads() {
    let fixture = Fixture::new("revision");
    let cwd = fixture.path(&fixture.workspace);
    std::fs::write(fixture.workspace.join("note.txt"), "before").unwrap();

    let (running, mut ws) = admitted(&fixture).await;
    let first = read_inline(&mut ws, "first", &cwd, "note.txt", None, None).await;
    let file = &first["payload"]["file"];
    let revision = file["revision"].as_str().unwrap().to_string();
    let modified_at = file["modifiedAt"].as_str().unwrap().to_string();

    let unchanged = read_inline(&mut ws, "same", &cwd, "note.txt", None, Some(&revision)).await;
    assert_eq!(
        unchanged["payload"],
        json!({
            "cwd": cwd,
            "path": "note.txt",
            "mode": "file",
            "directory": null,
            "file": null,
            "error": null,
            "requestId": "same",
            "notModified": true,
            "revision": revision,
            "modifiedAt": modified_at,
            "size": 6,
            "mimeType": "text/plain",
            "kind": "text",
        })
    );

    std::fs::write(fixture.workspace.join("note.txt"), "after-longer").unwrap();
    let changed = read_inline(&mut ws, "stale", &cwd, "note.txt", None, Some(&revision)).await;
    assert!(changed["payload"].get("notModified").is_none());
    assert_eq!(changed["payload"]["error"], Value::Null);
    assert_eq!(changed["payload"]["file"]["content"], "after-longer");
    assert_ne!(changed["payload"]["file"]["revision"], revision);

    std::fs::write(fixture.workspace.join("big.txt"), "123456").unwrap();
    let over_budget = read_inline(
        &mut ws,
        "budget-check",
        &cwd,
        "big.txt",
        Some(5),
        Some("stale"),
    )
    .await;
    assert_eq!(
        over_budget["payload"]["error"],
        "File is too large to display"
    );

    running.shutdown().await;
}

#[tokio::test]
async fn accept_binary_streams_frames_and_keeps_json_for_errors_and_not_modified() {
    let fixture = Fixture::new("stream");
    let cwd = fixture.path(&fixture.workspace);
    let mut content = Vec::with_capacity(OUTBOUND_CHUNK_BYTES + 500);
    content.extend(std::iter::repeat_n(b'a', OUTBOUND_CHUNK_BYTES));
    content.extend(std::iter::repeat_n(b'b', 500));
    std::fs::write(fixture.workspace.join("large.txt"), &content).unwrap();
    std::fs::write(fixture.workspace.join("pic.png"), png()).unwrap();
    std::fs::write(fixture.workspace.join("empty.txt"), "").unwrap();
    std::fs::write(fixture.workspace.join("big.txt"), "123456").unwrap();

    let (running, mut ws) = admitted(&fixture).await;
    send_json(
        &mut ws,
        request("stream", &cwd, "large.txt", "file", Some(true), None, None),
    )
    .await;
    let mut frames = Vec::new();
    loop {
        match next_raw(&mut ws).await {
            Message::Binary(bytes) => {
                let frame = decode_file_transfer_frame(&bytes).expect("file transfer frame");
                let end = matches!(frame, FileTransferFrame::End { .. });
                frames.push(frame);
                if end {
                    break;
                }
            }
            Message::Text(text) => panic!("unexpected JSON during stream: {text}"),
            _ => unreachable!(),
        }
    }
    assert!(matches!(
        &frames[0],
        FileTransferFrame::Begin { request_id, metadata }
            if request_id == "stream"
                && metadata.mime == "text/plain"
                && metadata.size == content.len() as u64
                && metadata.encoding == FileEncoding::Utf8
                && metadata.revision.is_some()
                && metadata.file_name.is_none()
    ));
    let mut joined = Vec::new();
    let mut chunk_count = 0;
    let mut revision = None;
    if let FileTransferFrame::Begin { metadata, .. } = &frames[0] {
        revision = metadata.revision.clone();
    }
    for frame in &frames[1..frames.len() - 1] {
        match frame {
            FileTransferFrame::Chunk {
                request_id,
                payload,
            } => {
                assert_eq!(request_id, "stream");
                assert!(payload.len() <= OUTBOUND_CHUNK_BYTES);
                joined.extend_from_slice(payload);
                chunk_count += 1;
            }
            other => panic!("unexpected frame {other:?}"),
        }
    }
    assert_eq!(chunk_count, 2, "one full 256 KiB chunk and the remainder");
    assert_eq!(joined, content);
    assert!(matches!(
        frames.last(),
        Some(FileTransferFrame::End { request_id }) if request_id == "stream"
    ));

    // No JSON success frame follows the stream.
    send_json(
        &mut ws,
        json!({"type":"session","message":{"type":"ping","requestId":"after-stream"}}),
    )
    .await;
    let pong = next_json(&mut ws).await;
    assert_eq!(pong["message"]["type"], "pong");
    assert_eq!(pong["message"]["payload"]["requestId"], "after-stream");

    // Images stream their raw bytes and are labelled binary.
    send_json(
        &mut ws,
        request(
            "stream-png",
            &cwd,
            "pic.png",
            "file",
            Some(true),
            None,
            None,
        ),
    )
    .await;
    let begin = match next_raw(&mut ws).await {
        Message::Binary(bytes) => decode_file_transfer_frame(&bytes).expect("begin"),
        other => panic!("expected binary begin, got {other:?}"),
    };
    assert!(matches!(
        &begin,
        FileTransferFrame::Begin { request_id, metadata }
            if request_id == "stream-png"
                && metadata.mime == "image/png"
                && metadata.encoding == FileEncoding::Binary
                && metadata.size == png().len() as u64
    ));
    let chunk = match next_raw(&mut ws).await {
        Message::Binary(bytes) => decode_file_transfer_frame(&bytes).expect("chunk"),
        other => panic!("expected chunk, got {other:?}"),
    };
    assert!(matches!(
        chunk,
        FileTransferFrame::Chunk { ref payload, .. } if payload == &png()
    ));
    match next_raw(&mut ws).await {
        Message::Binary(bytes) => assert!(matches!(
            decode_file_transfer_frame(&bytes),
            Some(FileTransferFrame::End { ref request_id }) if request_id == "stream-png"
        )),
        other => panic!("expected end, got {other:?}"),
    }

    // An empty file is begin then end, with no chunk.
    send_json(
        &mut ws,
        request(
            "stream-empty",
            &cwd,
            "empty.txt",
            "file",
            Some(true),
            None,
            None,
        ),
    )
    .await;
    let first = match next_raw(&mut ws).await {
        Message::Binary(bytes) => decode_file_transfer_frame(&bytes).unwrap(),
        other => panic!("expected begin, got {other:?}"),
    };
    assert!(matches!(
        first,
        FileTransferFrame::Begin { metadata, .. } if metadata.size == 0 && metadata.encoding == FileEncoding::Utf8
    ));
    let last = match next_raw(&mut ws).await {
        Message::Binary(bytes) => decode_file_transfer_frame(&bytes).unwrap(),
        other => panic!("expected end, got {other:?}"),
    };
    assert!(matches!(last, FileTransferFrame::End { .. }));

    // Matching ifRevision answers JSON notModified with no binary frames.
    let revision = revision.expect("begin revision");
    send_json(
        &mut ws,
        request(
            "stream-not-modified",
            &cwd,
            "large.txt",
            "file",
            Some(true),
            None,
            Some(&revision),
        ),
    )
    .await;
    let not_modified = next_json(&mut ws).await;
    assert_eq!(not_modified["message"]["type"], "file_explorer_response");
    let payload = &not_modified["message"]["payload"];
    assert_eq!(payload["requestId"], "stream-not-modified");
    assert_eq!(payload["notModified"], true);
    assert_eq!(payload["revision"], revision.as_str());
    assert_eq!(payload["file"], Value::Null);
    assert_eq!(payload["directory"], Value::Null);
    assert_eq!(payload["error"], Value::Null);
    send_json(
        &mut ws,
        json!({"type":"session","message":{"type":"ping","requestId":"after-not-modified"}}),
    )
    .await;
    let pong = next_json(&mut ws).await;
    assert_eq!(
        pong["message"]["payload"]["requestId"],
        "after-not-modified"
    );

    // A stale revision streams the current content.
    send_json(
        &mut ws,
        request(
            "stream-stale",
            &cwd,
            "pic.png",
            "file",
            Some(true),
            None,
            Some("stale"),
        ),
    )
    .await;
    let begin = match next_raw(&mut ws).await {
        Message::Binary(bytes) => decode_file_transfer_frame(&bytes).unwrap(),
        other => panic!("expected begin, got {other:?}"),
    };
    assert!(matches!(
        begin,
        FileTransferFrame::Begin { ref request_id, .. } if request_id == "stream-stale"
    ));
    loop {
        match next_raw(&mut ws).await {
            Message::Binary(bytes) => {
                if matches!(
                    decode_file_transfer_frame(&bytes),
                    Some(FileTransferFrame::End { .. })
                ) {
                    break;
                }
            }
            other => panic!("expected binary frame, got {other:?}"),
        }
    }

    // Errors stay JSON even when binary was accepted, with no binary frames.
    for (id, path, max, expected) in [
        (
            "stream-missing",
            "missing.txt",
            None,
            "ENOENT: no such file or directory, open '",
        ),
        (
            "stream-budget",
            "big.txt",
            Some(5),
            "File is too large to display",
        ),
    ] {
        send_json(
            &mut ws,
            request(id, &cwd, path, "file", Some(true), max, None),
        )
        .await;
        let response = next_json(&mut ws).await;
        assert_eq!(response["message"]["type"], "file_explorer_response");
        assert_eq!(response["message"]["payload"]["requestId"], id);
        assert!(response["message"]["payload"]["file"].is_null());
        assert!(response["message"]["payload"]["directory"].is_null());
        let error = response["message"]["payload"]["error"].as_str().unwrap();
        if id == "stream-missing" {
            assert!(error.starts_with(expected), "{error}");
            assert!(error.contains(&cwd), "{error}");
        } else {
            assert_eq!(error, expected);
        }
    }

    running.shutdown().await;
}

#[tokio::test]
async fn tilde_expands_against_the_user_home() {
    let fixture = Fixture::new("tilde");

    let (running, mut ws) = admitted(&fixture).await;
    let home_list = list(&mut ws, "tilde-home", "~", ".").await;
    assert_eq!(home_list["payload"]["error"], Value::Null, "{home_list}");
    assert_eq!(home_list["payload"]["path"], ".");
    assert!(
        !home_list["payload"]["directory"]["entries"]
            .as_array()
            .unwrap()
            .is_empty()
    );

    let workspace = fixture.path(&fixture.workspace);
    let escaped = read_inline(
        &mut ws,
        "tilde-outside",
        &workspace,
        "~/burrow-definitely-not-here.txt",
        None,
        None,
    )
    .await;
    assert_eq!(
        escaped["payload"]["error"],
        "Access outside of workspace is not allowed"
    );

    running.shutdown().await;
}

#[tokio::test]
async fn daemon_state_guard_covers_secrets_allowed_leaves_and_owner_manifest() {
    let fixture = Fixture::new("guard");
    let project = fixture.workspace.join("project");
    std::fs::create_dir_all(&project).unwrap();
    std::fs::write(project.join("notes.txt"), "project file").unwrap();
    let paseo = fixture.paseo_home.clone();
    let worktree = paseo.join("worktrees/proj/feature");
    std::fs::create_dir_all(&worktree).unwrap();
    std::fs::write(worktree.join("README.md"), "worktree file").unwrap();
    for (dir, file, body) in [
        ("uploads/upload-1", "pasted.txt", "uploaded"),
        ("paseo-attachments", "a.txt", "attachment"),
        ("desktop-attachments", "b.txt", "desktop"),
        ("plans", "feature.md", "# Plan"),
        (
            "workspaces/wks_0123456789abcdef/nested",
            "notes.txt",
            "ok\n",
        ),
    ] {
        let folder = paseo.join(dir);
        std::fs::create_dir_all(&folder).unwrap();
        std::fs::write(folder.join(file), body).unwrap();
    }
    let manifest_dir = paseo.join("native-message-images/v1");
    std::fs::create_dir_all(&manifest_dir).unwrap();
    std::fs::write(manifest_dir.join("manifest.json"), "{\"version\":1}").unwrap();
    let secrets = [
        "local-credential",
        "local-credential.abc.tmp",
        "daemon-keypair.json",
        ".daemon-keypair.json.123.abc",
        "client-keypair.json",
        "hub-relationship.json",
        ".hub-relationship.json.123.abc",
        "hub-relationship.invalid-1.json",
        "hub-credentials.json",
        ".hub-credentials.json.123.abc.tmp",
        "hosts.json",
        ".hosts-abc.tmp",
    ];
    for secret in secrets {
        std::fs::write(paseo.join(secret), "secret").unwrap();
    }
    std::fs::create_dir_all(paseo.join("terminal-worker")).unwrap();
    std::fs::write(
        paseo.join("terminal-worker/worker.json"),
        "{\"secret\":true}",
    )
    .unwrap();
    std::fs::write(paseo.join("config.json"), "{}").unwrap();
    std::fs::write(paseo.join("daemon.log"), "daemon started\n").unwrap();
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(
            paseo.join("local-credential"),
            project.join("credential-link"),
        )
        .unwrap();
        std::os::unix::fs::symlink(&paseo, project.join("home-link")).unwrap();
        std::os::unix::fs::symlink(
            paseo.join("local-credential"),
            worktree.join("credential-link"),
        )
        .unwrap();
    }

    let (running, mut ws) = admitted(&fixture).await;
    let paseo_text = fixture.path(&paseo);
    let project_text = fixture.path(&project);

    // Allowed leaves and ordinary workspace files are readable.
    for (cwd, path, content) in [
        (
            fixture.path(&worktree),
            "README.md".to_string(),
            "worktree file",
        ),
        (
            paseo_text.clone(),
            "worktrees/proj/feature/README.md".to_string(),
            "worktree file",
        ),
        (
            paseo
                .join("uploads/upload-1")
                .to_string_lossy()
                .into_owned(),
            "pasted.txt".to_string(),
            "uploaded",
        ),
        (
            paseo_text.clone(),
            "paseo-attachments/a.txt".to_string(),
            "attachment",
        ),
        (
            paseo_text.clone(),
            "desktop-attachments/b.txt".to_string(),
            "desktop",
        ),
        (paseo_text.clone(), "plans/feature.md".to_string(), "# Plan"),
        (
            paseo_text.clone(),
            "workspaces/wks_0123456789abcdef/nested/notes.txt".to_string(),
            "ok\n",
        ),
        (
            project_text.clone(),
            "notes.txt".to_string(),
            "project file",
        ),
        (
            manifest_dir.to_string_lossy().into_owned(),
            "manifest.json".to_string(),
            "{\"version\":1}",
        ),
        (
            paseo_text.clone(),
            "native-message-images/v1/manifest.json".to_string(),
            "{\"version\":1}",
        ),
    ] {
        let response = read_inline(&mut ws, "allowed", &cwd, &path, None, None).await;
        assert_eq!(response["payload"]["error"], Value::Null, "{cwd} {path}");
        assert_eq!(response["payload"]["file"]["content"], json!(content));
    }

    // Secrets are refused even for the owner, directly or through symlinks.
    for (cwd, path) in [
        (paseo_text.clone(), "local-credential".to_string()),
        (paseo_text.clone(), "local-credential.abc.tmp".to_string()),
        (paseo_text.clone(), "daemon-keypair.json".to_string()),
        (
            paseo_text.clone(),
            ".daemon-keypair.json.123.abc".to_string(),
        ),
        (paseo_text.clone(), "client-keypair.json".to_string()),
        (paseo_text.clone(), "hub-relationship.json".to_string()),
        (
            paseo_text.clone(),
            "hub-relationship.invalid-1.json".to_string(),
        ),
        (paseo_text.clone(), "hub-credentials.json".to_string()),
        (paseo_text.clone(), "hosts.json".to_string()),
        (paseo_text.clone(), ".hosts-abc.tmp".to_string()),
        (
            paseo_text.clone(),
            "terminal-worker/worker.json".to_string(),
        ),
        (
            fixture.path(&fixture.root),
            "paseo-home/daemon-keypair.json".to_string(),
        ),
        (
            project_text.clone(),
            "../../paseo-home/local-credential".to_string(),
        ),
        (project_text.clone(), "credential-link".to_string()),
        (
            project_text.clone(),
            "home-link/local-credential".to_string(),
        ),
        (fixture.path(&worktree), "credential-link".to_string()),
    ] {
        let response = read_inline(&mut ws, "secret", &cwd, &path, None, None).await;
        assert!(response["payload"]["file"].is_null(), "{cwd} {path}");
        assert_eq!(
            response["payload"]["error"], "Access to Paseo daemon state is not allowed",
            "{cwd} {path}"
        );
    }

    // A path outside both the workspace and daemon state gets the workspace wording.
    let outside = read_inline(
        &mut ws,
        "outside",
        &project_text,
        "../other.txt",
        None,
        None,
    )
    .await;
    assert_eq!(
        outside["payload"]["error"],
        "Access outside of workspace is not allowed"
    );

    // Owner may read settings/logs and list the daemon home, with secrets filtered.
    for path in ["config.json", "daemon.log"] {
        let response = read_inline(&mut ws, "owner", &paseo_text, path, None, None).await;
        assert_eq!(response["payload"]["error"], Value::Null, "{path}");
    }
    let listing = list(&mut ws, "owner-list", &paseo_text, ".").await;
    assert_eq!(listing["payload"]["error"], Value::Null);
    let names: Vec<&str> = listing["payload"]["directory"]["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry["name"].as_str().unwrap())
        .collect();
    assert!(names.contains(&"config.json"), "{names:?}");
    assert!(names.contains(&"daemon.log"), "{names:?}");
    assert!(names.contains(&"uploads"), "{names:?}");
    assert!(names.contains(&"native-message-images"), "{names:?}");
    for secret in secrets {
        assert!(!names.contains(&secret), "{secret} leaked in {names:?}");
    }
    assert!(!names.contains(&"terminal-worker"), "{names:?}");
    for (cwd, path) in [
        (paseo_text.clone(), ".".to_string()),
        (fixture.path(&fixture.root), "paseo-home".to_string()),
    ] {
        let allowed = list(&mut ws, "owner-list-path", &cwd, &path).await;
        assert_eq!(allowed["payload"]["error"], Value::Null, "{cwd} {path}");
        assert!(!allowed["payload"]["directory"].is_null(), "{cwd} {path}");
    }
    #[cfg(unix)]
    {
        let linked = list(&mut ws, "linked-home", &project_text, "home-link").await;
        assert_eq!(
            linked["payload"]["error"],
            "Access outside of workspace is not allowed"
        );
        assert!(linked["payload"]["directory"].is_null());
    }

    running.shutdown().await;
}

#[tokio::test]
async fn handler_never_creates_the_paseo_home() {
    let fixture = Fixture::new("no-create");
    let missing_home = fixture.root.join("absent-paseo-home");
    let mut config = Config::ephemeral();
    config.paseo_home = Some(missing_home.clone());
    let running = start(Daemon::new(config)).await.expect("start");
    let mut ws = connect(&running).await;
    send_json(
        &mut ws,
        json!({
            "type": "hello", "clientId": "cid_no_create", "clientType": "mobile",
            "protocolVersion": 1, "appVersion": "file-explorer-test",
            "capabilities": {"hello_rejection": true},
        }),
    )
    .await;
    let _ = next_json(&mut ws).await;

    let home_text = missing_home.to_string_lossy().into_owned();
    let listed = list(&mut ws, "missing-list", &home_text, ".").await;
    assert!(
        listed["payload"]["error"]
            .as_str()
            .unwrap()
            .starts_with("ENOENT:")
    );
    let manifest_cwd = format!("{home_text}/native-message-images/v1");
    let read = read_inline(
        &mut ws,
        "missing-read",
        &manifest_cwd,
        "none.json",
        Some(131072),
        None,
    )
    .await;
    assert!(
        read["payload"]["error"]
            .as_str()
            .unwrap()
            .contains("ENOENT")
    );
    assert!(read["payload"]["file"].is_null());
    assert!(
        !missing_home.exists(),
        "file_explorer_request must not create $PASEO_HOME"
    );
    running.shutdown().await;
}

#[tokio::test]
async fn prompt_attachment_images_remain_readable_through_file_explorer() {
    let fixture = Fixture::new("attachments");
    let home = fixture.root.join("burrow-home");
    std::fs::create_dir_all(&home).unwrap();
    let mut config = Config::ephemeral();
    config.home = Some(home);
    config.paseo_home = Some(fixture.paseo_home.clone());
    let running = start(Daemon::new(config)).await.expect("start");
    let bytes = png();
    let kept = running.daemon.attachments.keep(&[burrow_provider::Image {
        data: STANDARD.encode(&bytes),
        mime_type: "image/png".into(),
    }]);
    assert_eq!(kept.len(), 1);
    let path = PathBuf::from(kept[0]["path"].as_str().unwrap());
    let dir = path.parent().unwrap().to_string_lossy().into_owned();
    let name = path.file_name().unwrap().to_string_lossy().into_owned();

    let mut ws = connect(&running).await;
    send_json(
        &mut ws,
        json!({
            "type": "hello", "clientId": "cid_attachments", "clientType": "mobile",
            "protocolVersion": 1, "appVersion": "file-explorer-test",
            "capabilities": {"hello_rejection": true},
        }),
    )
    .await;
    let _ = next_json(&mut ws).await;

    let response = read_inline(&mut ws, "attachment", &dir, &name, None, None).await;
    assert_eq!(response["payload"]["error"], Value::Null);
    assert_eq!(response["payload"]["file"]["kind"], "image");
    assert_eq!(response["payload"]["file"]["encoding"], "base64");
    assert_eq!(response["payload"]["file"]["mimeType"], "image/png");
    assert_eq!(
        response["payload"]["file"]["content"],
        STANDARD.encode(&bytes).as_str()
    );

    let absolute = path.to_string_lossy().into_owned();
    let from_root = read_inline(&mut ws, "abs", "/", &absolute, None, None).await;
    assert_eq!(from_root["payload"]["error"], Value::Null, "{from_root}");
    assert_eq!(
        from_root["payload"]["file"]["content"],
        STANDARD.encode(&bytes).as_str()
    );

    // Burrow's legacy empty-cwd attachment request keeps working.
    let legacy = explorer(
        &mut ws,
        request("legacy", "", &absolute, "file", None, None, None),
    )
    .await;
    assert_eq!(legacy["payload"]["error"], Value::Null, "{legacy}");
    assert_eq!(
        legacy["payload"]["file"]["content"],
        STANDARD.encode(&bytes).as_str()
    );

    running.shutdown().await;
}
