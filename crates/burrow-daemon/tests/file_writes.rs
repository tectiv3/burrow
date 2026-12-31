//! `fs.entry.create.request`, `fs.file.write.request` and
//! `file.upload.request` with inbound binary upload frames, over the wire.

use std::path::{Path, PathBuf};
use std::time::Duration;

use base64::{Engine, engine::general_purpose::STANDARD};
use burrow_daemon::{Config, Daemon, Running, start};
use burrow_protocol::file_transfer::{
    FileBeginMetadata, FileEncoding, FileTransferFrame, OPCODE_FILE_BEGIN,
};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::net::TcpStream;
use tokio::time::{Instant, sleep, timeout};
use tokio_tungstenite::tungstenite::{Error, Message};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

type Ws = WebSocketStream<MaybeTlsStream<TcpStream>>;
const WAIT: Duration = Duration::from_secs(15);
const MODIFIED_AT: &str = "2026-05-02T00:00:00.000Z";

struct Fixture {
    root: PathBuf,
    workspace: PathBuf,
    paseo_home: PathBuf,
}

impl Fixture {
    fn new(name: &str) -> Self {
        let root = std::env::temp_dir().join(format!(
            "burrow-file-writes-{name}-{}",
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

async fn send_binary(ws: &mut Ws, bytes: Vec<u8>) {
    ws.send(Message::binary(bytes)).await.expect("send binary");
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
            "type": "hello", "clientId": "cid_file_writes_test", "clientType": "mobile",
            "protocolVersion": 1, "appVersion": "file-writes-test",
            "capabilities": {"hello_rejection": true},
        }),
    )
    .await;
    let info = next_json(&mut ws).await;
    assert_eq!(info["message"]["payload"]["status"], "server_info");
    (running, ws)
}

async fn rpc(ws: &mut Ws, message: Value, expected: &str) -> Value {
    send_json(ws, json!({"type": "session", "message": message})).await;
    let frame = next_json(ws).await;
    assert_eq!(frame["type"], "session");
    assert_eq!(frame["message"]["type"], expected);
    frame["message"].clone()
}

async fn explorer_read(ws: &mut Ws, id: &str, cwd: &str, path: &str) -> Value {
    rpc(
        ws,
        json!({
            "type": "file_explorer_request", "requestId": id,
            "cwd": cwd, "path": path, "mode": "file",
        }),
        "file_explorer_response",
    )
    .await
}

async fn create_entry(
    ws: &mut Ws,
    id: &str,
    cwd: &str,
    parent: &str,
    name: &str,
    kind: &str,
) -> Value {
    rpc(
        ws,
        json!({
            "type": "fs.entry.create.request", "requestId": id,
            "cwd": cwd, "parentPath": parent, "name": name, "kind": kind,
        }),
        "fs.entry.create.response",
    )
    .await
}

async fn write_file(
    ws: &mut Ws,
    id: &str,
    cwd: &str,
    path: &str,
    content: &str,
    encoding: Option<&str>,
    expected_modified_at: &str,
    expected_revision: Option<&str>,
) -> Value {
    let mut message = json!({
        "type": "fs.file.write.request", "requestId": id,
        "cwd": cwd, "path": path, "content": content,
        "expectedModifiedAt": expected_modified_at,
    });
    if let Some(encoding) = encoding {
        message["contentEncoding"] = encoding.into();
    }
    if let Some(revision) = expected_revision {
        message["expectedRevision"] = revision.into();
    }
    rpc(ws, message, "fs.file.write.response").await
}

fn upload_request(id: &str, file_name: &str, mime: &str, size: u64) -> Value {
    json!({
        "type": "file.upload.request",
        "requestId": id,
        "fileName": file_name,
        "mimeType": mime,
        "size": size,
        "modifiedAt": MODIFIED_AT,
    })
}

fn begin_frame(id: &str, mime: &str, size: u64, file_name: &str) -> Vec<u8> {
    FileTransferFrame::Begin {
        request_id: id.into(),
        metadata: FileBeginMetadata {
            mime: mime.into(),
            size,
            encoding: FileEncoding::Binary,
            modified_at: MODIFIED_AT.into(),
            revision: None,
            file_name: Some(file_name.into()),
        },
    }
    .encode()
    .unwrap()
}

fn chunk_frame(id: &str, payload: &[u8]) -> Vec<u8> {
    FileTransferFrame::Chunk {
        request_id: id.into(),
        payload: payload.to_vec(),
    }
    .encode()
    .unwrap()
}

fn end_frame(id: &str) -> Vec<u8> {
    FileTransferFrame::End {
        request_id: id.into(),
    }
    .encode()
    .unwrap()
}

fn upload_entries(paseo_home: &Path) -> Vec<String> {
    let uploads = paseo_home.join("uploads");
    let Ok(entries) = std::fs::read_dir(uploads) else {
        return Vec::new();
    };
    entries
        .filter_map(|entry| entry.ok())
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .collect()
}

#[tokio::test]
async fn server_info_advertises_file_features() {
    let fixture = Fixture::new("features");
    let running = fixture.running().await;
    let mut ws = connect(&running).await;
    send_json(
        &mut ws,
        json!({
            "type": "hello", "clientId": "cid_features", "clientType": "mobile",
            "protocolVersion": 1, "appVersion": "file-writes-test",
        }),
    )
    .await;
    let info = next_json(&mut ws).await;
    let features = &info["message"]["payload"]["features"];
    assert_eq!(features["fsEntryOps"], true);
    assert_eq!(features["workspaceFileEditing"], true);
    assert_eq!(features["fileByteWrites"], true);
    drop(ws);
    running.shutdown().await;
}

#[tokio::test]
async fn entry_create_shapes_success_conflicts_validation_and_guard() {
    let fixture = Fixture::new("create");
    let cwd = fixture.path(&fixture.workspace);
    let paseo = fixture.path(&fixture.paseo_home);
    let outside_dir = fixture.root.join("outside");
    std::fs::create_dir_all(&outside_dir).unwrap();
    std::fs::write(fixture.workspace.join("existing.txt"), "old").unwrap();
    std::fs::write(fixture.paseo_home.join("local-credential"), "secret").unwrap();

    let (running, mut ws) = admitted(&fixture).await;

    let created = create_entry(&mut ws, "create-file", &cwd, ".", "notes.txt", "file").await;
    assert_eq!(
        created["payload"],
        json!({
            "cwd": cwd, "parentPath": ".", "path": "notes.txt",
            "success": true, "error": null, "requestId": "create-file",
        })
    );
    let path = fixture.workspace.join("notes.txt");
    assert!(path.is_file());
    assert_eq!(std::fs::metadata(&path).unwrap().len(), 0);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o644
        );
    }

    let duplicate = create_entry(&mut ws, "create-dup", &cwd, ".", "notes.txt", "file").await;
    assert_eq!(
        duplicate["payload"],
        json!({
            "cwd": cwd, "parentPath": ".", "path": null,
            "success": false, "error": "\"notes.txt\" already exists",
            "requestId": "create-dup",
        })
    );

    let directory = create_entry(&mut ws, "create-dir", &cwd, ".", "docs", "directory").await;
    assert_eq!(
        directory["payload"],
        json!({
            "cwd": cwd, "parentPath": ".", "path": "docs",
            "success": true, "error": null, "requestId": "create-dir",
        })
    );
    assert!(fixture.workspace.join("docs").is_dir());
    let nested = create_entry(&mut ws, "create-nested", &cwd, "docs", "guide.md", "file").await;
    assert_eq!(nested["payload"]["path"], "docs/guide.md");
    assert_eq!(nested["payload"]["success"], true);

    let invalid = create_entry(&mut ws, "invalid", &cwd, ".", "..", "file").await;
    assert_eq!(invalid["payload"]["error"], "Invalid name");
    assert_eq!(invalid["payload"]["success"], false);
    let separators = create_entry(&mut ws, "sep", &cwd, ".", "a/b", "file").await;
    assert_eq!(
        separators["payload"]["error"],
        "Name cannot contain path separators"
    );
    let parent_file = create_entry(&mut ws, "parent-file", &cwd, "existing.txt", "x", "file").await;
    assert_eq!(
        parent_file["payload"]["error"],
        "Parent path is not a directory"
    );

    let secret = create_entry(&mut ws, "secret", &paseo, ".", "local-credential", "file").await;
    assert_eq!(secret["payload"]["success"], false);
    assert_eq!(
        secret["payload"]["error"],
        "Access to Paseo daemon state is not allowed"
    );
    let outside = create_entry(&mut ws, "outside", &cwd, "..", "x.txt", "file").await;
    assert_eq!(
        outside["payload"]["error"],
        "Access outside of workspace is not allowed"
    );
    assert!(!fixture.root.join("x.txt").exists());
    let empty_cwd = create_entry(&mut ws, "no-cwd", "  ", ".", "x.txt", "file").await;
    assert_eq!(empty_cwd["payload"]["error"], "cwd is required");
    assert_eq!(empty_cwd["payload"]["path"], Value::Null);

    running.shutdown().await;
}

#[tokio::test]
async fn file_write_checks_revisions_and_timestamps_and_never_creates() {
    let fixture = Fixture::new("write");
    let cwd = fixture.path(&fixture.workspace);
    let paseo = fixture.path(&fixture.paseo_home);
    let note = fixture.workspace.join("note.txt");
    std::fs::write(&note, "before").unwrap();
    std::fs::write(fixture.paseo_home.join("local-credential"), "secret").unwrap();
    std::fs::write(fixture.root.join("outside.txt"), "outside").unwrap();

    let (running, mut ws) = admitted(&fixture).await;
    let read = explorer_read(&mut ws, "read-before", &cwd, "note.txt").await;
    let file = &read["payload"]["file"];
    let revision = file["revision"].as_str().unwrap().to_string();

    let written = write_file(
        &mut ws,
        "write-rev",
        &cwd,
        "note.txt",
        "after",
        Some("utf-8"),
        "ignored-when-revision-set",
        Some(&revision),
    )
    .await;
    let result = &written["payload"]["result"];
    assert_eq!(result["status"], "written", "{result}");
    assert_eq!(result["size"], 5);
    let new_revision = result["revision"].as_str().unwrap().to_string();
    assert_ne!(new_revision, revision);
    assert_eq!(std::fs::read_to_string(&note).unwrap(), "after");

    let reread = explorer_read(&mut ws, "read-after", &cwd, "note.txt").await;
    assert_eq!(reread["payload"]["file"]["content"], "after");
    assert_eq!(reread["payload"]["file"]["revision"], new_revision.as_str());
    let new_modified_at = reread["payload"]["file"]["modifiedAt"]
        .as_str()
        .unwrap()
        .to_string();

    let stale_revision = write_file(
        &mut ws,
        "stale-rev",
        &cwd,
        "note.txt",
        "stale edit",
        None,
        &new_modified_at,
        Some(&revision),
    )
    .await;
    let result = &stale_revision["payload"]["result"];
    assert_eq!(result["status"], "conflict");
    assert_eq!(result["version"]["status"], "ready");
    assert_eq!(result["version"]["cwd"], cwd.as_str());
    assert_eq!(result["version"]["path"], "note.txt");
    assert_eq!(result["version"]["size"], 5);
    assert_eq!(result["version"]["revision"], new_revision.as_str());
    assert_eq!(result["version"]["modifiedAt"], new_modified_at.as_str());
    assert_eq!(std::fs::read_to_string(&note).unwrap(), "after");

    let stale_time = write_file(
        &mut ws,
        "stale-time",
        &cwd,
        "note.txt",
        "stale time edit",
        None,
        "2020-01-01T00:00:00.000Z",
        None,
    )
    .await;
    assert_eq!(stale_time["payload"]["result"]["status"], "conflict");
    assert_eq!(
        stale_time["payload"]["result"]["version"]["revision"],
        new_revision.as_str()
    );
    assert_eq!(std::fs::read_to_string(&note).unwrap(), "after");

    let timestamp_write = write_file(
        &mut ws,
        "time-write",
        &cwd,
        "note.txt",
        "by timestamp",
        None,
        &new_modified_at,
        None,
    )
    .await;
    assert_eq!(timestamp_write["payload"]["result"]["status"], "written");

    let missing = write_file(
        &mut ws,
        "missing",
        &cwd,
        "missing.txt",
        "never created",
        None,
        MODIFIED_AT,
        None,
    )
    .await;
    let result = &missing["payload"]["result"];
    assert_eq!(result["status"], "conflict");
    assert_eq!(
        result["version"],
        json!({"status": "missing", "cwd": cwd, "path": "missing.txt"})
    );
    assert!(!fixture.workspace.join("missing.txt").exists());

    let secret = write_file(
        &mut ws,
        "secret",
        &paseo,
        "local-credential",
        "changed",
        None,
        MODIFIED_AT,
        None,
    )
    .await;
    assert_eq!(
        secret["payload"]["result"],
        json!({
            "status": "error",
            "error": "Access to Paseo daemon state is not allowed",
        })
    );
    assert_eq!(
        std::fs::read_to_string(fixture.paseo_home.join("local-credential")).unwrap(),
        "secret"
    );

    let outside = write_file(
        &mut ws,
        "outside",
        &cwd,
        "../outside.txt",
        "hack",
        None,
        MODIFIED_AT,
        None,
    )
    .await;
    assert_eq!(
        outside["payload"]["result"],
        json!({
            "status": "error",
            "error": "Access outside of workspace is not allowed",
        })
    );
    assert_eq!(
        std::fs::read_to_string(fixture.root.join("outside.txt")).unwrap(),
        "outside"
    );

    running.shutdown().await;
}

#[tokio::test]
async fn file_write_handles_base64_binary_guards_and_size_limit() {
    let fixture = Fixture::new("write-bytes");
    let cwd = fixture.path(&fixture.workspace);
    let blob = fixture.workspace.join("blob.dat");
    std::fs::write(&blob, [0u8, 1, 2]).unwrap();
    std::fs::write(fixture.workspace.join("note.txt"), "text").unwrap();
    std::fs::create_dir(fixture.workspace.join("docs")).unwrap();

    let (running, mut ws) = admitted(&fixture).await;
    let read = explorer_read(&mut ws, "read-blob", &cwd, "blob.dat").await;
    let revision = read["payload"]["file"]["revision"]
        .as_str()
        .unwrap()
        .to_string();
    let modified_at = read["payload"]["file"]["modifiedAt"]
        .as_str()
        .unwrap()
        .to_string();

    let binary_edit = write_file(
        &mut ws,
        "binary-utf8",
        &cwd,
        "blob.dat",
        "not bytes",
        Some("utf-8"),
        &modified_at,
        Some(&revision),
    )
    .await;
    assert_eq!(
        binary_edit["payload"]["result"],
        json!({"status": "error", "error": "Binary files cannot be edited"})
    );

    let bytes = [0xffu8, 0x00, 0xfe];
    let encoded = STANDARD.encode(bytes);
    let written = write_file(
        &mut ws,
        "binary-base64",
        &cwd,
        "blob.dat",
        &encoded,
        Some("base64"),
        &modified_at,
        Some(&revision),
    )
    .await;
    assert_eq!(
        written["payload"]["result"]["status"], "written",
        "{written}"
    );
    assert_eq!(written["payload"]["result"]["size"], 3);
    assert_eq!(std::fs::read(&blob).unwrap(), bytes);

    let too_big = "x".repeat(1024 * 1024 + 1);
    let read_note = explorer_read(&mut ws, "read-note", &cwd, "note.txt").await;
    let note_revision = read_note["payload"]["file"]["revision"]
        .as_str()
        .unwrap()
        .to_string();
    let note_modified = read_note["payload"]["file"]["modifiedAt"]
        .as_str()
        .unwrap()
        .to_string();
    let too_large = write_file(
        &mut ws,
        "too-large",
        &cwd,
        "note.txt",
        &too_big,
        None,
        &note_modified,
        Some(&note_revision),
    )
    .await;
    assert_eq!(
        too_large["payload"]["result"],
        json!({"status": "error", "error": "File is too large to edit"})
    );
    let directory = write_file(
        &mut ws,
        "directory",
        &cwd,
        "docs",
        "x",
        None,
        MODIFIED_AT,
        None,
    )
    .await;
    assert_eq!(
        directory["payload"]["result"],
        json!({"status": "error", "error": "Requested path is not a file"})
    );
    let empty_cwd = write_file(
        &mut ws,
        "no-cwd",
        "   ",
        "note.txt",
        "x",
        None,
        MODIFIED_AT,
        None,
    )
    .await;
    assert_eq!(
        empty_cwd["payload"]["result"],
        json!({"status": "error", "error": "cwd is required"})
    );
    assert_eq!(
        std::fs::read_to_string(fixture.workspace.join("note.txt")).unwrap(),
        "text"
    );

    // No temporary files linger after edits.
    let temp_files: Vec<_> = std::fs::read_dir(&fixture.workspace)
        .unwrap()
        .filter_map(|entry| entry.ok())
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .filter(|name| name.starts_with(".paseo-") && name.ends_with(".tmp"))
        .collect();
    assert!(temp_files.is_empty(), "{temp_files:?}");

    running.shutdown().await;
}

#[tokio::test]
async fn upload_round_trips_binary_frames_and_path_is_readable() {
    let fixture = Fixture::new("upload");

    let (running, mut ws) = admitted(&fixture).await;
    send_json(
        &mut ws,
        json!({"type": "session", "message": upload_request("upload-1", "notes.txt", "text/plain", 11)}),
    )
    .await;
    send_binary(
        &mut ws,
        begin_frame("upload-1", "text/plain", 11, "notes.txt"),
    )
    .await;
    send_binary(&mut ws, chunk_frame("upload-1", b"hello")).await;
    send_binary(&mut ws, chunk_frame("upload-1", b" world")).await;
    send_binary(&mut ws, end_frame("upload-1")).await;
    let response = next_json(&mut ws).await;
    assert_eq!(response["message"]["type"], "file.upload.response");
    let payload = &response["message"]["payload"];
    assert_eq!(payload["requestId"], "upload-1");
    assert_eq!(payload["error"], Value::Null);
    let file = &payload["file"];
    assert_eq!(file["type"], "uploaded_file");
    let id = file["id"].as_str().unwrap();
    assert!(id.starts_with("upload_"), "{id}");
    assert_eq!(id.len(), "upload_".len() + 36);
    assert_eq!(file["fileName"], "notes.txt");
    assert_eq!(file["mimeType"], "text/plain");
    assert_eq!(file["size"], 11);
    assert!(file.get("role").is_none());
    let path = PathBuf::from(file["path"].as_str().unwrap());
    assert!(path.is_absolute(), "{}", path.display());
    assert_eq!(
        path,
        fixture
            .paseo_home
            .join("uploads")
            .join(id)
            .join("notes.txt")
    );
    assert_eq!(std::fs::read_to_string(&path).unwrap(), "hello world");

    // The returned attachment path is readable through file_explorer_request.
    let parent = path.parent().unwrap().to_string_lossy().into_owned();
    let read = explorer_read(&mut ws, "read-upload", &parent, "notes.txt").await;
    assert_eq!(read["payload"]["error"], Value::Null);
    assert_eq!(read["payload"]["file"]["content"], "hello world");

    // Empty uploads are Begin then End with size 0.
    send_json(
        &mut ws,
        json!({"type": "session", "message": upload_request("upload-empty", "empty.bin", "application/octet-stream", 0)}),
    )
    .await;
    send_binary(
        &mut ws,
        begin_frame("upload-empty", "application/octet-stream", 0, "empty.bin"),
    )
    .await;
    send_binary(&mut ws, end_frame("upload-empty")).await;
    let response = next_json(&mut ws).await;
    let payload = &response["message"]["payload"];
    assert_eq!(payload["requestId"], "upload-empty");
    assert_eq!(payload["error"], Value::Null);
    let empty_path = PathBuf::from(payload["file"]["path"].as_str().unwrap());
    assert!(empty_path.exists());
    assert_eq!(std::fs::metadata(&empty_path).unwrap().len(), 0);
    assert_eq!(payload["file"]["size"], 0);

    // Traversal in the supplied fileName is sanitized to a basename inside uploads.
    send_json(
        &mut ws,
        json!({"type": "session", "message": upload_request("upload-traversal", "../../etc/passwd", "text/plain", 5)}),
    )
    .await;
    send_binary(
        &mut ws,
        begin_frame("upload-traversal", "text/plain", 5, "../../etc/passwd"),
    )
    .await;
    send_binary(&mut ws, chunk_frame("upload-traversal", b"hello")).await;
    send_binary(&mut ws, end_frame("upload-traversal")).await;
    let response = next_json(&mut ws).await;
    let payload = &response["message"]["payload"];
    assert_eq!(payload["error"], Value::Null, "{payload}");
    assert_eq!(payload["file"]["fileName"], "passwd");
    let path = PathBuf::from(payload["file"]["path"].as_str().unwrap());
    assert!(path.starts_with(fixture.paseo_home.join("uploads")));
    assert_eq!(path.file_name().unwrap(), "passwd");
    assert_eq!(std::fs::read_to_string(&path).unwrap(), "hello");
    assert!(!fixture.root.join("etc/passwd").exists());

    // A control/Windows-forbidden name is sanitized on disk and in the response.
    send_json(
        &mut ws,
        json!({"type": "session", "message": upload_request("upload-sanitize", "a<b>:\"c|?*.txt", "text/plain", 1)}),
    )
    .await;
    send_binary(
        &mut ws,
        begin_frame("upload-sanitize", "text/plain", 1, "a<b>:\"c|?*.txt"),
    )
    .await;
    send_binary(&mut ws, chunk_frame("upload-sanitize", b"x")).await;
    send_binary(&mut ws, end_frame("upload-sanitize")).await;
    let response = next_json(&mut ws).await;
    assert_eq!(
        response["message"]["payload"]["file"]["fileName"],
        "a_b___c___.txt"
    );

    running.shutdown().await;
}

#[tokio::test]
async fn upload_failures_return_error_envelopes_and_leave_no_files() {
    let fixture = Fixture::new("upload-errors");
    let (running, mut ws) = admitted(&fixture).await;

    async fn expect_upload_error(
        ws: &mut Ws,
        fixture: &Fixture,
        id: &str,
        request: Value,
        frames: Vec<Vec<u8>>,
    ) -> (Value, Vec<String>) {
        let before = upload_entries(&fixture.paseo_home);
        send_json(ws, json!({"type": "session", "message": request})).await;
        for frame in frames {
            send_binary(ws, frame).await;
        }
        let response = next_json(ws).await;
        assert_eq!(response["message"]["type"], "file.upload.response");
        let payload = response["message"]["payload"].clone();
        assert_eq!(payload["requestId"], id);
        assert_eq!(payload["file"], Value::Null);
        assert!(payload["error"].is_string(), "{payload}");
        assert_eq!(
            upload_entries(&fixture.paseo_home),
            before,
            "failed upload left files for {id}"
        );
        (payload, before)
    }

    let (payload, _) = expect_upload_error(
        &mut ws,
        &fixture,
        "mismatch",
        upload_request("mismatch", "a.txt", "text/plain", 5),
        vec![
            begin_frame("mismatch", "text/plain", 5, "a.txt"),
            chunk_frame("mismatch", b"abc"),
            end_frame("mismatch"),
        ],
    )
    .await;
    assert_eq!(
        payload["error"],
        "Upload size mismatch: expected 5, received 3."
    );

    let (payload, _) = expect_upload_error(
        &mut ws,
        &fixture,
        "overflow",
        upload_request("overflow", "a.txt", "text/plain", 2),
        vec![
            begin_frame("overflow", "text/plain", 2, "a.txt"),
            chunk_frame("overflow", b"abc"),
        ],
    )
    .await;
    assert_eq!(
        payload["error"],
        "Upload exceeded declared size: expected 2, received 3."
    );

    let (payload, _) = expect_upload_error(
        &mut ws,
        &fixture,
        "repeat",
        upload_request("repeat", "a.txt", "text/plain", 2),
        vec![
            begin_frame("repeat", "text/plain", 2, "a.txt"),
            begin_frame("repeat", "text/plain", 2, "a.txt"),
        ],
    )
    .await;
    assert_eq!(payload["error"], "Upload begin frame repeated.");

    let (payload, _) = expect_upload_error(
        &mut ws,
        &fixture,
        "early-chunk",
        upload_request("early-chunk", "a.txt", "text/plain", 2),
        vec![chunk_frame("early-chunk", b"ab")],
    )
    .await;
    assert_eq!(payload["error"], "Upload chunks arrived before file begin.");

    let (payload, _) = expect_upload_error(
        &mut ws,
        &fixture,
        "early-end",
        upload_request("early-end", "a.txt", "text/plain", 2),
        vec![end_frame("early-end")],
    )
    .await;
    assert_eq!(payload["error"], "Upload ended before file begin.");

    // Malformed metadata is dropped per P0.1: it does not act as a FileBegin,
    // so the following FileEnd still reports an upload that never began.
    let request_id = "malformed";
    let mut malformed_begin = vec![OPCODE_FILE_BEGIN, request_id.len() as u8];
    malformed_begin.extend_from_slice(request_id.as_bytes());
    malformed_begin.extend_from_slice(&[0, 50, b'{']);
    let (payload, _) = expect_upload_error(
        &mut ws,
        &fixture,
        request_id,
        upload_request(request_id, "a.txt", "text/plain", 2),
        vec![malformed_begin, end_frame(request_id)],
    )
    .await;
    assert_eq!(payload["error"], "Upload ended before file begin.");

    running.shutdown().await;
}

#[tokio::test]
async fn incomplete_upload_on_early_close_leaves_no_file_or_response() {
    let fixture = Fixture::new("upload-close");
    let (running, mut ws) = admitted(&fixture).await;
    send_json(
        &mut ws,
        json!({"type": "session", "message": upload_request("interrupted", "notes.txt", "text/plain", 11)}),
    )
    .await;
    send_binary(
        &mut ws,
        begin_frame("interrupted", "text/plain", 11, "notes.txt"),
    )
    .await;
    send_binary(&mut ws, chunk_frame("interrupted", b"hello")).await;

    // Without FileEnd there is no response; a ping still answers.
    send_json(
        &mut ws,
        json!({"type": "session", "message": {"type": "ping", "requestId": "still-open"}}),
    )
    .await;
    let pong = next_json(&mut ws).await;
    assert_eq!(pong["message"]["type"], "pong");
    assert_eq!(pong["message"]["payload"]["requestId"], "still-open");
    assert!(upload_entries(&fixture.paseo_home).is_empty());

    // Closing the socket mid-upload cleans up and leaves no partial upload.
    ws.close(None).await.unwrap();
    drop(ws);
    sleep(Duration::from_millis(200)).await;
    assert!(upload_entries(&fixture.paseo_home).is_empty());

    // A new connection must not see the old pending request.
    let mut second = connect(&running).await;
    send_json(
        &mut second,
        json!({
            "type": "hello", "clientId": "cid_file_writes_second", "clientType": "mobile",
            "protocolVersion": 1, "appVersion": "file-writes-test",
        }),
    )
    .await;
    let _ = next_json(&mut second).await;
    send_binary(&mut second, end_frame("interrupted")).await;
    send_json(
        &mut second,
        json!({"type": "session", "message": {"type": "ping", "requestId": "second-open"}}),
    )
    .await;
    let pong = next_json(&mut second).await;
    assert_eq!(pong["message"]["type"], "pong");

    drop(second);
    running.shutdown().await;
}
