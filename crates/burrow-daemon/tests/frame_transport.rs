//! Wire tests for 0x31 chunked framing, capability negotiation and file-transfer frame dispatch.

use std::time::Duration;

use base64::{Engine, engine::general_purpose::STANDARD};
use burrow_daemon::{Config, Daemon, Running, start};
use burrow_protocol::file_transfer::{OPCODE_FILE_BEGIN, OPCODE_FILE_CHUNK, OPCODE_FILE_END};
use burrow_protocol::frame_transport::{
    DIRECT_WEBSOCKET_FRAME_BYTES, FLAG_END, FLAG_START, MAX_WEBSOCKET_MESSAGE_BYTES,
    OPCODE_CHUNKED_FRAME,
};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::net::TcpStream;
use tokio::time::{Instant, sleep, timeout};
use tokio_tungstenite::tungstenite::{Error, Message};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

type Ws = WebSocketStream<MaybeTlsStream<TcpStream>>;

const WAIT: Duration = Duration::from_secs(5);

async fn start_daemon() -> Running {
    start(Daemon::new(Config::ephemeral()))
        .await
        .expect("start")
}

async fn connect(running: &Running) -> Ws {
    let url = running.url();
    let deadline = Instant::now() + Duration::from_secs(2);
    let mut pause = Duration::from_millis(10);
    loop {
        match connect_async(url.as_str()).await {
            Ok((ws, _)) => return ws,
            Err(Error::Io(err)) if Instant::now() < deadline => {
                eprintln!("connect to {url} failed, retrying: {err}");
                sleep(pause).await;
                pause = (pause * 2).min(Duration::from_millis(200));
            }
            Err(err) => panic!("connect to {url}: {err}"),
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
        Message::Binary(bytes) => panic!("expected text json, got {} binary bytes", bytes.len()),
        _ => unreachable!(),
    }
}

async fn close_of(ws: &mut Ws) -> (u16, String) {
    loop {
        match timeout(WAIT, ws.next()).await.expect("close in time") {
            Some(Ok(Message::Close(Some(frame)))) => {
                return (frame.code.into(), frame.reason.to_string());
            }
            Some(Ok(Message::Close(None))) | None | Some(Err(_)) => panic!("no close frame"),
            Some(Ok(_)) => {}
        }
    }
}

async fn admitted_with_caps(running: &Running, capabilities: Option<Value>) -> (Ws, Value) {
    let mut ws = connect(running).await;
    let mut hello = json!({
        "type": "hello", "clientId": "cid_frame_transport_test", "clientType": "mobile",
        "protocolVersion": 1, "appVersion": "frame-transport-test",
    });
    if let Some(capabilities) = capabilities {
        hello["capabilities"] = capabilities;
    }
    send_json(&mut ws, hello).await;
    let info = next_json(&mut ws).await;
    (ws, info)
}

fn chunk_wire(kind: u8, flags: u8, payload: &[u8]) -> Vec<u8> {
    let mut bytes = vec![OPCODE_CHUNKED_FRAME, 1, kind, flags];
    bytes.extend_from_slice(payload);
    bytes
}

async fn send_chunk(ws: &mut Ws, kind: u8, flags: u8, payload: &[u8]) {
    ws.send(Message::binary(chunk_wire(kind, flags, payload)))
        .await
        .expect("send chunk");
}

#[tokio::test]
async fn server_info_advertises_binary_chunking_and_file_editing() {
    let running = start_daemon().await;
    let (ws, info) = admitted_with_caps(&running, None).await;
    assert_eq!(info["message"]["type"], "status");
    let payload = &info["message"]["payload"];
    assert_eq!(payload["status"], "server_info");
    assert_eq!(payload["features"]["binaryChunkingV1"], true);
    assert_eq!(payload["features"]["fsEntryOps"], true);
    assert_eq!(payload["features"]["workspaceFileEditing"], true);
    assert_eq!(payload["features"]["fileByteWrites"], true);
    drop(ws);
    running.shutdown().await;
}

#[tokio::test]
async fn chunked_receive_accepts_split_text_and_binary_when_negotiated() {
    let running = start_daemon().await;
    let (mut ws, _) = admitted_with_caps(&running, Some(json!({"binary_chunking_v1": true}))).await;

    let ping = json!({
        "type": "session",
        "message": {"type": "ping", "requestId": "split-ping", "clientSentAt": 7},
    })
    .to_string();
    let split = ping.len() / 2;
    send_chunk(&mut ws, 0, FLAG_START, &ping.as_bytes()[..split]).await;
    send_chunk(&mut ws, 0, FLAG_END, &ping.as_bytes()[split..]).await;
    let pong = next_json(&mut ws).await;
    assert_eq!(pong["message"]["type"], "pong");
    assert_eq!(pong["message"]["payload"]["requestId"], "split-ping");
    assert_eq!(pong["message"]["payload"]["clientSentAt"], 7);

    // An unknown binary opcode split across two chunks proves binary
    // reassembly reaches dispatch: the server answers with its normal
    // unknown-binary status error.
    let payload = [0xff, 1, 2, 3];
    send_chunk(&mut ws, 1, FLAG_START, &payload[..2]).await;
    send_chunk(&mut ws, 1, FLAG_END, &payload[2..]).await;
    let error = next_json(&mut ws).await;
    assert_eq!(error["message"]["type"], "status");
    assert_eq!(error["message"]["payload"]["status"], "error");
    assert_eq!(
        error["message"]["payload"]["message"],
        "Invalid message: unknown binary frame"
    );

    // A multi-chunk middle frame works too, with no response between chunks.
    let ping = json!({
        "type": "session",
        "message": {"type": "ping", "requestId": "three-chunks"},
    })
    .to_string();
    let third = ping.len() / 3;
    send_chunk(&mut ws, 0, FLAG_START, &ping.as_bytes()[..third]).await;
    send_chunk(&mut ws, 0, 0, &ping.as_bytes()[third..third * 2]).await;
    send_chunk(&mut ws, 0, FLAG_END, &ping.as_bytes()[third * 2..]).await;
    let pong = next_json(&mut ws).await;
    assert_eq!(pong["message"]["payload"]["requestId"], "three-chunks");

    send_json(
        &mut ws,
        json!({"type": "session", "message": {"type": "ping", "requestId": "plain"}}),
    )
    .await;
    let pong = next_json(&mut ws).await;
    assert_eq!(pong["message"]["payload"]["requestId"], "plain");
    drop(ws);
    running.shutdown().await;
}

#[tokio::test]
async fn chunked_frames_require_negotiated_capability() {
    let running = start_daemon().await;
    let (mut ws, _) = admitted_with_caps(&running, None).await;
    send_chunk(&mut ws, 0, FLAG_START | FLAG_END, b"{}").await;
    assert_eq!(
        close_of(&mut ws).await,
        (1002, "Invalid frame transport".into())
    );
    drop(ws);
    running.shutdown().await;
}

#[tokio::test]
async fn bad_chunked_frames_close_with_1002() {
    let running = start_daemon().await;
    let cases: Vec<(&str, Vec<Message>)> = vec![
        (
            "bad version",
            vec![Message::binary(vec![0x31, 2, 0, 3, 65])],
        ),
        ("bad kind", vec![Message::binary(vec![0x31, 1, 2, 3, 65])]),
        (
            "bad flags",
            vec![Message::binary(vec![0x31, 1, 0, 0x08, 65])],
        ),
        (
            "encoded flag",
            vec![Message::binary(vec![0x31, 1, 0, 0x07, 65])],
        ),
        ("short chunk", vec![Message::binary(vec![0x31, 1, 0, 3])]),
        (
            "continuation without start",
            vec![Message::binary(chunk_wire(0, FLAG_END, b"a"))],
        ),
        (
            "repeated start",
            vec![
                Message::binary(chunk_wire(0, FLAG_START, b"a")),
                Message::binary(chunk_wire(0, FLAG_START, b"b")),
            ],
        ),
        (
            "kind changed",
            vec![
                Message::binary(chunk_wire(0, FLAG_START, b"a")),
                Message::binary(chunk_wire(1, FLAG_END, b"b")),
            ],
        ),
        (
            "interrupted by text",
            vec![
                Message::binary(chunk_wire(0, FLAG_START, b"a")),
                Message::text("{\"type\":\"ping\"}"),
            ],
        ),
        (
            "interrupted by binary",
            vec![
                Message::binary(chunk_wire(0, FLAG_START, b"a")),
                Message::binary(vec![0xff, 1]),
            ],
        ),
        (
            "invalid utf8 text",
            vec![Message::binary(chunk_wire(
                0,
                FLAG_START | FLAG_END,
                &[0xff],
            ))],
        ),
    ];
    for (name, frames) in cases {
        let (mut ws, _) =
            admitted_with_caps(&running, Some(json!({"binary_chunking_v1": true}))).await;
        for frame in frames {
            ws.send(frame).await.expect("send");
        }
        assert_eq!(
            close_of(&mut ws).await,
            (1002, "Invalid frame transport".into()),
            "{name}"
        );
    }
    running.shutdown().await;
}

#[tokio::test]
async fn oversized_chunked_message_closes_with_1002() {
    let running = start_daemon().await;
    let (mut ws, _) = admitted_with_caps(&running, Some(json!({"binary_chunking_v1": true}))).await;
    let chunk = vec![0u8; 8 * 1024 * 1024];
    let full_chunks = MAX_WEBSOCKET_MESSAGE_BYTES / chunk.len();
    for index in 0..full_chunks {
        let flags = if index == 0 { FLAG_START } else { 0 };
        ws.send(Message::binary(chunk_wire(1, flags, &chunk)))
            .await
            .expect("send full chunk");
    }
    // Cross the 100 MiB logical cap on the final chunk.
    let last = vec![0u8; 8 * 1024 * 1024];
    ws.send(Message::binary(chunk_wire(1, FLAG_END, &last)))
        .await
        .expect("send last chunk");
    assert_eq!(
        close_of(&mut ws).await,
        (1002, "Invalid frame transport".into())
    );
    drop(ws);
    running.shutdown().await;
}

#[tokio::test]
async fn outbound_chunking_follows_hello_capability() {
    let home = std::env::temp_dir().join(format!("burrow-frame-test-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&home).unwrap();
    let mut config = Config::ephemeral();
    config.home = Some(home.clone());
    let running = start(Daemon::new(config)).await.expect("start");
    let large_bytes = vec![b'A'; 700 * 1024];
    let large_b64 = STANDARD.encode(&large_bytes);
    let kept = running.daemon.attachments.keep(&[burrow_provider::Image {
        data: large_b64.clone(),
        mime_type: "image/png".into(),
    }]);
    assert_eq!(kept.len(), 1);
    let path = kept[0]["path"].as_str().unwrap().to_string();

    let request = json!({
        "type": "session",
        "message": {
            "type": "file_explorer_request",
            "cwd": "",
            "path": path,
            "mode": "file",
            "requestId": "large-read",
        }
    });
    let request_text = request.to_string();
    assert!(request_text.len() < DIRECT_WEBSOCKET_FRAME_BYTES);

    // A cap-advertising client receives the >512 KiB JSON response as 0x31 chunks.
    let (mut chunked, info) =
        admitted_with_caps(&running, Some(json!({"binary_chunking_v1": true}))).await;
    assert_eq!(
        info["message"]["payload"]["features"]["binaryChunkingV1"],
        true
    );
    send_json(&mut chunked, request.clone()).await;
    let mut assembled = Vec::new();
    let mut chunk_frames = 0;
    loop {
        let message = next_raw(&mut chunked).await;
        let Message::Binary(bytes) = message else {
            panic!("expected chunked binary frame, got {message:?}");
        };
        assert!(bytes.len() <= DIRECT_WEBSOCKET_FRAME_BYTES);
        assert_eq!(bytes[0], OPCODE_CHUNKED_FRAME);
        assert_eq!(bytes[1], 1);
        assert_eq!(bytes[2], 0, "text kind");
        let flags = bytes[3];
        if chunk_frames == 0 {
            assert_eq!(flags & FLAG_START, FLAG_START);
            assert_eq!(flags & FLAG_END, 0);
        } else {
            assert_eq!(flags & FLAG_START, 0);
        }
        assembled.extend_from_slice(&bytes[4..]);
        chunk_frames += 1;
        if flags & FLAG_END != 0 {
            break;
        }
    }
    assert!(chunk_frames > 1);
    let response: Value = serde_json::from_slice(&assembled).expect("json");
    assert_eq!(response["message"]["type"], "file_explorer_response");
    assert_eq!(response["message"]["payload"]["requestId"], "large-read");
    assert_eq!(response["message"]["payload"]["file"]["content"], large_b64);

    // Without the capability the same response is one direct text frame.
    let (mut direct, _) = admitted_with_caps(&running, None).await;
    send_json(&mut direct, request).await;
    let message = next_raw(&mut direct).await;
    let Message::Text(text) = message else {
        panic!("expected direct text frame, got {message:?}");
    };
    assert!(text.len() > DIRECT_WEBSOCKET_FRAME_BYTES);
    let response: Value = serde_json::from_str(text.as_str()).expect("json");
    assert_eq!(response["message"]["type"], "file_explorer_response");
    assert_eq!(response["message"]["payload"]["file"]["content"], large_b64);

    drop(chunked);
    drop(direct);
    running.shutdown().await;
    std::fs::remove_dir_all(&home).ok();
}

#[tokio::test]
async fn malformed_file_transfer_frames_are_dropped_not_closed() {
    let running = start_daemon().await;
    let (mut ws, _) = admitted_with_caps(&running, Some(json!({"binary_chunking_v1": true}))).await;

    // FileBegin whose metadata length does not match its body.
    let malformed_begin = vec![OPCODE_FILE_BEGIN, 3, b'r', b'e', b'q', 0, 5, b'{'];
    ws.send(Message::binary(malformed_begin)).await.unwrap();
    // FileEnd with a non-empty body.
    ws.send(Message::binary(vec![
        OPCODE_FILE_END,
        3,
        b'r',
        b'e',
        b'q',
        1,
    ]))
    .await
    .unwrap();
    // A well-formed frame for an unknown upload request is silently ignored.
    ws.send(Message::binary(vec![
        OPCODE_FILE_CHUNK,
        3,
        b'r',
        b'e',
        b'q',
        1,
        2,
    ]))
    .await
    .unwrap();

    send_json(
        &mut ws,
        json!({"type": "session", "message": {"type": "ping", "requestId": "still-open"}}),
    )
    .await;
    let pong = next_json(&mut ws).await;
    assert_eq!(pong["message"]["type"], "pong");
    assert_eq!(pong["message"]["payload"]["requestId"], "still-open");
    drop(ws);
    running.shutdown().await;
}
