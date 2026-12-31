//! File-transfer binary frames and the streaming helpers built on them.
//!
//! Layout matches `packages/protocol/src/binary-frames/file-transfer-wire.ts`.
//! There are no binary error opcodes: malformed frames decode to `None` and are
//! dropped, and failures for a live request are JSON responses.

use std::collections::HashMap;
use std::fmt;

use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const OPCODE_FILE_BEGIN: u8 = 0x10;
pub const OPCODE_FILE_CHUNK: u8 = 0x11;
pub const OPCODE_FILE_END: u8 = 0x12;

pub const MAX_REQUEST_ID_BYTES: usize = 0xff;
pub const MAX_METADATA_BYTES: usize = 0xffff;
/// File reads the daemon streams as `FileChunk` frames.
pub const OUTBOUND_CHUNK_BYTES: usize = 256 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum FileEncoding {
    #[serde(rename = "utf-8")]
    Utf8,
    #[serde(rename = "binary")]
    Binary,
}

impl FileEncoding {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Utf8 => "utf-8",
            Self::Binary => "binary",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "utf-8" => Some(Self::Utf8),
            "binary" => Some(Self::Binary),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FileBeginMetadata {
    pub mime: String,
    pub size: u64,
    pub encoding: FileEncoding,
    pub modified_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revision: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file_name: Option<String>,
}

impl FileBeginMetadata {
    /// Parses the JSON metadata payload, validating the same fields as the
    /// reference wire decoder and ignoring unknown fields.
    pub fn from_json(bytes: &[u8]) -> Option<Self> {
        let value: Value = serde_json::from_slice(bytes).ok()?;
        Self::from_value(&value)
    }

    pub fn from_value(value: &Value) -> Option<Self> {
        let record = value.as_object()?;
        let mime = record.get("mime")?.as_str()?;
        if mime.is_empty() {
            return None;
        }
        let size = match record.get("size")? {
            Value::Number(number) => {
                if let Some(size) = number.as_u64() {
                    size
                } else {
                    let size = number.as_f64()?;
                    if !size.is_finite()
                        || size < 0.0
                        || size.fract() != 0.0
                        || size > u64::MAX as f64
                    {
                        return None;
                    }
                    size as u64
                }
            }
            _ => return None,
        };
        let encoding = FileEncoding::parse(record.get("encoding")?.as_str()?)?;
        let modified_at = record.get("modifiedAt")?.as_str()?.to_string();
        let revision = optional_string(record.get("revision"))?;
        let file_name = optional_string(record.get("fileName"))?;
        Some(Self {
            mime: mime.to_string(),
            size,
            encoding,
            modified_at,
            revision,
            file_name,
        })
    }
}

/// Present optional fields must be strings, including when their JSON value is
/// `null`, as in the reference decoder.
fn optional_string(value: Option<&Value>) -> Option<Option<String>> {
    match value {
        None => Some(None),
        Some(Value::String(text)) => Some(Some(text.clone())),
        Some(_) => None,
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FileTransferFrame {
    Begin {
        request_id: String,
        metadata: FileBeginMetadata,
    },
    Chunk {
        request_id: String,
        payload: Vec<u8>,
    },
    End {
        request_id: String,
    },
}

impl FileTransferFrame {
    pub fn request_id(&self) -> &str {
        match self {
            Self::Begin { request_id, .. }
            | Self::Chunk { request_id, .. }
            | Self::End { request_id } => request_id,
        }
    }

    pub fn opcode(&self) -> u8 {
        match self {
            Self::Begin { .. } => OPCODE_FILE_BEGIN,
            Self::Chunk { .. } => OPCODE_FILE_CHUNK,
            Self::End { .. } => OPCODE_FILE_END,
        }
    }

    pub fn encode(&self) -> Result<Vec<u8>, FileFrameError> {
        match self {
            Self::Begin {
                request_id,
                metadata,
            } => encode_file_begin(request_id, metadata),
            Self::Chunk {
                request_id,
                payload,
            } => encode_file_chunk(request_id, payload),
            Self::End { request_id } => encode_file_end(request_id),
        }
    }

    pub fn decode(bytes: &[u8]) -> Option<Self> {
        if bytes.len() < 2 {
            return None;
        }
        let opcode = bytes[0];
        if !matches!(
            opcode,
            OPCODE_FILE_BEGIN | OPCODE_FILE_CHUNK | OPCODE_FILE_END
        ) {
            return None;
        }
        let request_id_length = bytes[1] as usize;
        if request_id_length == 0 || request_id_length > bytes.len() - 2 {
            return None;
        }
        let request_id = std::str::from_utf8(&bytes[2..2 + request_id_length])
            .ok()?
            .to_string();
        let body = &bytes[2 + request_id_length..];
        match opcode {
            OPCODE_FILE_BEGIN => {
                if body.len() < 2 {
                    return None;
                }
                let metadata_length = u16::from_be_bytes([body[0], body[1]]) as usize;
                if metadata_length != body.len() - 2 {
                    return None;
                }
                let metadata = FileBeginMetadata::from_json(&body[2..])?;
                Some(Self::Begin {
                    request_id,
                    metadata,
                })
            }
            OPCODE_FILE_CHUNK => Some(Self::Chunk {
                request_id,
                payload: body.to_vec(),
            }),
            OPCODE_FILE_END => {
                if !body.is_empty() {
                    return None;
                }
                Some(Self::End { request_id })
            }
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FileFrameError {
    EmptyRequestId,
    RequestIdTooLong,
    MetadataTooLong,
    InvalidMetadata,
    NotStarted,
    AlreadyStarted,
    AlreadyFinished,
}

impl fmt::Display for FileFrameError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyRequestId => f.write_str("File transfer requestId is required"),
            Self::RequestIdTooLong => f.write_str("File transfer requestId is too long"),
            Self::MetadataTooLong => f.write_str("FileBegin metadata is too long"),
            Self::InvalidMetadata => f.write_str("FileBegin metadata is not serializable"),
            Self::NotStarted => f.write_str("File stream has not started"),
            Self::AlreadyStarted => f.write_str("File stream already started"),
            Self::AlreadyFinished => f.write_str("File stream already finished"),
        }
    }
}

impl std::error::Error for FileFrameError {}

fn request_id_bytes(request_id: &str) -> Result<&[u8], FileFrameError> {
    let bytes = request_id.as_bytes();
    if bytes.is_empty() {
        return Err(FileFrameError::EmptyRequestId);
    }
    if bytes.len() > MAX_REQUEST_ID_BYTES {
        return Err(FileFrameError::RequestIdTooLong);
    }
    Ok(bytes)
}

pub fn encode_file_transfer_frame(frame: &FileTransferFrame) -> Result<Vec<u8>, FileFrameError> {
    frame.encode()
}

pub fn decode_file_transfer_frame(bytes: &[u8]) -> Option<FileTransferFrame> {
    FileTransferFrame::decode(bytes)
}

pub fn encode_file_begin(
    request_id: &str,
    metadata: &FileBeginMetadata,
) -> Result<Vec<u8>, FileFrameError> {
    let request_id = request_id_bytes(request_id)?;
    let metadata = serde_json::to_vec(metadata).map_err(|_| FileFrameError::InvalidMetadata)?;
    if metadata.len() > MAX_METADATA_BYTES {
        return Err(FileFrameError::MetadataTooLong);
    }
    let mut bytes = Vec::with_capacity(4 + request_id.len() + metadata.len());
    bytes.push(OPCODE_FILE_BEGIN);
    bytes.push(request_id.len() as u8);
    bytes.extend_from_slice(request_id);
    bytes.extend_from_slice(&(metadata.len() as u16).to_be_bytes());
    bytes.extend_from_slice(&metadata);
    Ok(bytes)
}

pub fn encode_file_chunk(request_id: &str, payload: &[u8]) -> Result<Vec<u8>, FileFrameError> {
    let request_id = request_id_bytes(request_id)?;
    let mut bytes = Vec::with_capacity(2 + request_id.len() + payload.len());
    bytes.push(OPCODE_FILE_CHUNK);
    bytes.push(request_id.len() as u8);
    bytes.extend_from_slice(request_id);
    bytes.extend_from_slice(payload);
    Ok(bytes)
}

pub fn encode_file_end(request_id: &str) -> Result<Vec<u8>, FileFrameError> {
    let request_id = request_id_bytes(request_id)?;
    let mut bytes = Vec::with_capacity(2 + request_id.len());
    bytes.push(OPCODE_FILE_END);
    bytes.push(request_id.len() as u8);
    bytes.extend_from_slice(request_id);
    Ok(bytes)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StreamState {
    Ready,
    Streaming,
    Finished,
}

/// Per-request encoder for a file read: emits one `FileBegin`, one or more
/// `FileChunk`s, and one `FileEnd`. State errors catch a stream that is driven
/// out of order before anything malformed reaches the socket.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutboundFileStream {
    request_id: String,
    metadata: FileBeginMetadata,
    state: StreamState,
}

impl OutboundFileStream {
    pub fn new(
        request_id: impl Into<String>,
        metadata: FileBeginMetadata,
    ) -> Result<Self, FileFrameError> {
        let request_id = request_id.into();
        request_id_bytes(&request_id)?;
        Ok(Self {
            request_id,
            metadata,
            state: StreamState::Ready,
        })
    }

    pub fn request_id(&self) -> &str {
        &self.request_id
    }

    pub fn metadata(&self) -> &FileBeginMetadata {
        &self.metadata
    }

    pub fn begin(&mut self) -> Result<Vec<u8>, FileFrameError> {
        match self.state {
            StreamState::Ready => {
                let frame = encode_file_begin(&self.request_id, &self.metadata)?;
                self.state = StreamState::Streaming;
                Ok(frame)
            }
            StreamState::Streaming => Err(FileFrameError::AlreadyStarted),
            StreamState::Finished => Err(FileFrameError::AlreadyFinished),
        }
    }

    pub fn chunk(&mut self, payload: &[u8]) -> Result<Vec<u8>, FileFrameError> {
        match self.state {
            StreamState::Ready => Err(FileFrameError::NotStarted),
            StreamState::Streaming => encode_file_chunk(&self.request_id, payload),
            StreamState::Finished => Err(FileFrameError::AlreadyFinished),
        }
    }

    pub fn end(&mut self) -> Result<Vec<u8>, FileFrameError> {
        match self.state {
            StreamState::Ready => Err(FileFrameError::NotStarted),
            StreamState::Streaming => {
                let frame = encode_file_end(&self.request_id)?;
                self.state = StreamState::Finished;
                Ok(frame)
            }
            StreamState::Finished => Err(FileFrameError::AlreadyFinished),
        }
    }

    pub fn is_finished(&self) -> bool {
        self.state == StreamState::Finished
    }
}

/// Splits `bytes` into [`OUTBOUND_CHUNK_BYTES`] chunks and emits the complete
/// file stream. An empty file emits just Begin followed by End.
pub fn stream_outbound_file(
    request_id: &str,
    metadata: &FileBeginMetadata,
    bytes: &[u8],
    mut emit: impl FnMut(Vec<u8>),
) -> Result<(), FileFrameError> {
    let mut stream = OutboundFileStream::new(request_id, metadata.clone())?;
    emit(stream.begin()?);
    for chunk in bytes.chunks(OUTBOUND_CHUNK_BYTES) {
        emit(stream.chunk(chunk)?);
    }
    emit(stream.end()?);
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CollectedUpload {
    pub request_id: String,
    pub metadata: FileBeginMetadata,
    pub bytes: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UploadEvent {
    /// No pending upload for this request id, or a malformed frame was
    /// dropped before reaching the collector.
    Ignored,
    Started {
        request_id: String,
    },
    Chunk {
        request_id: String,
        received: u64,
    },
    Completed(CollectedUpload),
    /// The pending upload was removed. The caller emits the JSON error.
    Failed {
        request_id: String,
        error: String,
    },
}

#[derive(Debug)]
struct PendingUpload {
    expected_size: u64,
    metadata: Option<FileBeginMetadata>,
    bytes: Vec<u8>,
    received: u64,
}

enum UploadStep {
    Started,
    Chunk(u64),
    Completed(FileBeginMetadata),
}

/// Collects inbound upload frames keyed by request id. `expect` is called
/// when the JSON `file.upload.request` creates the pending upload, matching
/// Paseo's per-source upload store, so frames for unknown request ids are
/// ignored rather than starting a new upload.
#[derive(Debug, Default)]
pub struct UploadCollector {
    pending: HashMap<String, PendingUpload>,
}

impl UploadCollector {
    pub fn new() -> Self {
        Self::default()
    }

    /// Starts (or replaces) the pending upload for `request_id`.
    pub fn expect(&mut self, request_id: impl Into<String>, expected_size: u64) {
        self.pending.insert(
            request_id.into(),
            PendingUpload {
                expected_size,
                metadata: None,
                bytes: Vec::new(),
                received: 0,
            },
        );
    }

    pub fn cancel(&mut self, request_id: &str) -> bool {
        self.pending.remove(request_id).is_some()
    }

    pub fn has_pending(&self, request_id: &str) -> bool {
        self.pending.contains_key(request_id)
    }

    pub fn is_empty(&self) -> bool {
        self.pending.is_empty()
    }

    pub fn receive(&mut self, frame: FileTransferFrame) -> UploadEvent {
        let request_id = frame.request_id().to_string();
        if !self.pending.contains_key(&request_id) {
            return UploadEvent::Ignored;
        }
        let step = {
            let upload = self
                .pending
                .get_mut(&request_id)
                .expect("checked pending upload exists");
            match frame {
                FileTransferFrame::Begin { metadata, .. } => {
                    if upload.metadata.is_some() {
                        Err("Upload begin frame repeated.".to_string())
                    } else {
                        upload.metadata = Some(metadata);
                        Ok(UploadStep::Started)
                    }
                }
                FileTransferFrame::Chunk { payload, .. } => {
                    if upload.metadata.is_none() {
                        Err("Upload chunks arrived before file begin.".to_string())
                    } else {
                        let received = upload.received.saturating_add(payload.len() as u64);
                        if received > upload.expected_size {
                            Err(format!(
                                "Upload exceeded declared size: expected {}, received {}.",
                                upload.expected_size, received
                            ))
                        } else {
                            upload.bytes.extend_from_slice(&payload);
                            upload.received = received;
                            Ok(UploadStep::Chunk(received))
                        }
                    }
                }
                FileTransferFrame::End { .. } => match upload.metadata.take() {
                    None => Err("Upload ended before file begin.".to_string()),
                    Some(metadata) => {
                        if upload.received != upload.expected_size {
                            Err(format!(
                                "Upload size mismatch: expected {}, received {}.",
                                upload.expected_size, upload.received
                            ))
                        } else {
                            Ok(UploadStep::Completed(metadata))
                        }
                    }
                },
            }
        };
        match step {
            Ok(UploadStep::Started) => UploadEvent::Started { request_id },
            Ok(UploadStep::Chunk(received)) => UploadEvent::Chunk {
                request_id,
                received,
            },
            Ok(UploadStep::Completed(metadata)) => {
                let upload = self
                    .pending
                    .remove(&request_id)
                    .expect("completed upload was pending");
                UploadEvent::Completed(CollectedUpload {
                    request_id,
                    metadata,
                    bytes: upload.bytes,
                })
            }
            Err(error) => {
                self.pending.remove(&request_id);
                UploadEvent::Failed { request_id, error }
            }
        }
    }

    /// Decodes one encoded frame; a malformed frame is ignored (dropped), as
    /// required by the file-transfer wire decoder.
    pub fn receive_encoded(&mut self, bytes: &[u8]) -> UploadEvent {
        match decode_file_transfer_frame(bytes) {
            Some(frame) => self.receive(frame),
            None => UploadEvent::Ignored,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn metadata() -> FileBeginMetadata {
        FileBeginMetadata {
            mime: "image/png".into(),
            size: 6,
            encoding: FileEncoding::Binary,
            modified_at: "2026-05-02T00:00:00.000Z".into(),
            revision: None,
            file_name: None,
        }
    }

    fn raw_begin(request_id: &str, metadata_json: &[u8], declared_len: Option<u16>) -> Vec<u8> {
        let rid = request_id.as_bytes();
        let len = declared_len.unwrap_or(metadata_json.len() as u16);
        let mut bytes = vec![OPCODE_FILE_BEGIN, rid.len() as u8];
        bytes.extend_from_slice(rid);
        bytes.extend_from_slice(&len.to_be_bytes());
        bytes.extend_from_slice(metadata_json);
        bytes
    }

    #[test]
    fn encodes_begin_as_opcode_request_id_prefix_and_json_metadata() {
        let encoded = encode_file_begin("req-1", &metadata()).unwrap();
        let request_id = b"req-1";
        let meta_json = serde_json::to_vec(&metadata()).unwrap();
        assert_eq!(encoded[0], OPCODE_FILE_BEGIN);
        assert_eq!(encoded[1], request_id.len() as u8);
        assert_eq!(&encoded[2..2 + request_id.len()], request_id);
        let offset = 2 + request_id.len();
        assert_eq!(
            u16::from_be_bytes([encoded[offset], encoded[offset + 1]]) as usize,
            meta_json.len()
        );
        assert_eq!(&encoded[offset + 2..], &meta_json);
        assert_eq!(
            decode_file_transfer_frame(&encoded),
            Some(FileTransferFrame::Begin {
                request_id: "req-1".into(),
                metadata: metadata(),
            })
        );
    }

    #[test]
    fn round_trips_every_opcode() {
        let payload = vec![0, 1, 2, 253, 254, 255];
        let frames = [
            FileTransferFrame::Begin {
                request_id: "req-1".into(),
                metadata: metadata(),
            },
            FileTransferFrame::Chunk {
                request_id: "req-1".into(),
                payload: payload.clone(),
            },
            FileTransferFrame::End {
                request_id: "req-1".into(),
            },
        ];
        for frame in frames {
            let encoded = frame.encode().unwrap();
            assert_eq!(FileTransferFrame::decode(&encoded), Some(frame));
        }

        let chunk = encode_file_chunk("req-1", &payload).unwrap();
        assert_eq!(chunk[0], OPCODE_FILE_CHUNK);
        assert_eq!(chunk[1], 5);
        assert_eq!(&chunk[2..7], b"req-1");
        assert_eq!(&chunk[7..], &payload);

        let end = encode_file_end("req-1").unwrap();
        assert_eq!(end, [OPCODE_FILE_END, 5, b'r', b'e', b'q', b'-', b'1']);
    }

    #[test]
    fn validates_metadata_and_ignores_unknown_fields() {
        let valid = json!({
            "mime": "image/png", "size": 1, "encoding": "binary",
            "modifiedAt": "2026-05-02T00:00:00.000Z", "extra": true,
        });
        let encoded = raw_begin("req-1", valid.to_string().as_bytes(), None);
        let decoded = decode_file_transfer_frame(&encoded).unwrap();
        assert_eq!(
            decoded,
            FileTransferFrame::Begin {
                request_id: "req-1".into(),
                metadata: FileBeginMetadata {
                    mime: "image/png".into(),
                    size: 1,
                    encoding: FileEncoding::Binary,
                    modified_at: "2026-05-02T00:00:00.000Z".into(),
                    revision: None,
                    file_name: None,
                },
            }
        );

        let rejects = |patch: Value| {
            let mut value = valid.clone();
            let object = value.as_object_mut().unwrap();
            for (key, field) in patch.as_object().unwrap() {
                object.insert(key.clone(), field.clone());
            }
            let encoded = raw_begin("req-1", value.to_string().as_bytes(), None);
            assert!(decode_file_transfer_frame(&encoded).is_none(), "{value}");
        };
        rejects(json!({"mime": ""}));
        rejects(json!({"mime": 1}));
        rejects(json!({"size": -1}));
        rejects(json!({"size": 1.5}));
        rejects(json!({"size": "1"}));
        rejects(json!({"encoding": "base64"}));
        rejects(json!({"modifiedAt": 1}));
        rejects(json!({"revision": null}));
        rejects(json!({"revision": 1}));
        rejects(json!({"fileName": null}));
        rejects(json!({"fileName": 1}));
    }

    #[test]
    fn optional_metadata_fields_encode_only_when_present() {
        let mut with_optional = metadata();
        with_optional.revision = Some("dev:ino:size:mtime".into());
        with_optional.file_name = Some("shot.png".into());
        let encoded = encode_file_begin("req-1", &with_optional).unwrap();
        let decoded = decode_file_transfer_frame(&encoded).unwrap();
        assert_eq!(
            decoded,
            FileTransferFrame::Begin {
                request_id: "req-1".into(),
                metadata: with_optional,
            }
        );
        let json: Value =
            serde_json::from_slice(&serde_json::to_vec(&metadata()).unwrap()).unwrap();
        assert!(json.get("revision").is_none());
        assert!(json.get("fileName").is_none());
    }

    #[test]
    fn rejects_malformed_frames_and_request_ids() {
        assert!(decode_file_transfer_frame(&[]).is_none());
        assert!(decode_file_transfer_frame(&[OPCODE_FILE_END, 0]).is_none());
        assert!(decode_file_transfer_frame(&[OPCODE_FILE_END, 6, 1]).is_none());
        assert!(decode_file_transfer_frame(&[0xff, 1, b'a']).is_none());
        assert!(decode_file_transfer_frame(&[OPCODE_FILE_END, 1, 0xff]).is_none());
        assert!(
            decode_file_transfer_frame(&[OPCODE_FILE_END, 1, b'a', 1]).is_none(),
            "FileEnd body must be empty"
        );
        assert!(decode_file_transfer_frame(&[OPCODE_FILE_CHUNK, 1]).is_none());

        let meta = serde_json::to_vec(&metadata()).unwrap();
        let mut short_meta = raw_begin("req-1", &meta, Some(meta.len() as u16 - 1));
        assert!(decode_file_transfer_frame(&short_meta).is_none());
        short_meta = raw_begin("req-1", &meta, Some(meta.len() as u16 + 1));
        assert!(decode_file_transfer_frame(&short_meta).is_none());
        assert!(decode_file_transfer_frame(&raw_begin("", &meta, None)).is_none());

        assert_eq!(
            encode_file_end("").unwrap_err(),
            FileFrameError::EmptyRequestId
        );
        assert_eq!(
            encode_file_end(&"x".repeat(256)).unwrap_err(),
            FileFrameError::RequestIdTooLong
        );
        assert_eq!(encode_file_end(&"x".repeat(255)).unwrap().len(), 257);
        let mut huge = metadata();
        huge.file_name = Some("x".repeat(MAX_METADATA_BYTES + 1));
        assert_eq!(
            encode_file_begin("req-1", &huge).unwrap_err(),
            FileFrameError::MetadataTooLong
        );
    }

    #[test]
    fn outbound_file_stream_emits_begin_256k_chunks_and_end() {
        let bytes: Vec<u8> = (0..(OUTBOUND_CHUNK_BYTES * 2 + 17))
            .map(|index| (index % 251) as u8)
            .collect();
        let mut meta = metadata();
        meta.size = bytes.len() as u64;
        meta.encoding = FileEncoding::Utf8;
        meta.revision = Some("rev-1".into());
        let mut frames = Vec::new();
        stream_outbound_file("req-stream", &meta, &bytes, |frame| frames.push(frame)).unwrap();
        assert_eq!(frames.len(), 5);
        let decoded: Vec<FileTransferFrame> = frames
            .iter()
            .map(|frame| decode_file_transfer_frame(frame).unwrap())
            .collect();
        assert_eq!(decoded[0].opcode(), OPCODE_FILE_BEGIN);
        assert_eq!(decoded[1].opcode(), OPCODE_FILE_CHUNK);
        assert_eq!(decoded[2].opcode(), OPCODE_FILE_CHUNK);
        assert_eq!(decoded[3].opcode(), OPCODE_FILE_CHUNK);
        assert_eq!(decoded[4].opcode(), OPCODE_FILE_END);
        assert_eq!(decoded[0].request_id(), "req-stream");
        assert_eq!(
            decoded[0],
            FileTransferFrame::Begin {
                request_id: "req-stream".into(),
                metadata: meta.clone(),
            }
        );
        for frame in &frames {
            let id_len = frame[1] as usize;
            assert_eq!(&frame[2..2 + id_len], b"req-stream");
        }
        let chunks: Vec<&[u8]> = decoded[1..4]
            .iter()
            .map(|frame| match frame {
                FileTransferFrame::Chunk { payload, .. } => payload.as_slice(),
                _ => unreachable!(),
            })
            .collect();
        assert_eq!(chunks[0].len(), OUTBOUND_CHUNK_BYTES);
        assert_eq!(chunks[1].len(), OUTBOUND_CHUNK_BYTES);
        assert_eq!(chunks[2].len(), 17);
        let mut reassembled = Vec::new();
        for chunk in chunks {
            reassembled.extend_from_slice(chunk);
        }
        assert_eq!(reassembled, bytes);
        assert_eq!(
            decoded[4],
            FileTransferFrame::End {
                request_id: "req-stream".into()
            }
        );

        // Empty files still delimit with Begin and End.
        let mut empty_meta = metadata();
        empty_meta.size = 0;
        let mut empty = Vec::new();
        stream_outbound_file("empty", &empty_meta, &[], |frame| empty.push(frame)).unwrap();
        assert_eq!(empty.len(), 2);
        assert_eq!(
            decode_file_transfer_frame(&empty[0]).unwrap().opcode(),
            OPCODE_FILE_BEGIN
        );
        assert_eq!(
            decode_file_transfer_frame(&empty[1]).unwrap().opcode(),
            OPCODE_FILE_END
        );
    }

    #[test]
    fn outbound_file_stream_enforces_order() {
        let mut stream = OutboundFileStream::new("req", metadata()).unwrap();
        assert_eq!(stream.chunk(b"x").unwrap_err(), FileFrameError::NotStarted);
        assert_eq!(stream.end().unwrap_err(), FileFrameError::NotStarted);
        stream.begin().unwrap();
        assert_eq!(stream.begin().unwrap_err(), FileFrameError::AlreadyStarted);
        stream.chunk(b"x").unwrap();
        stream.end().unwrap();
        assert_eq!(
            stream.chunk(b"x").unwrap_err(),
            FileFrameError::AlreadyFinished
        );
        assert_eq!(stream.end().unwrap_err(), FileFrameError::AlreadyFinished);
        assert!(stream.is_finished());
    }

    #[test]
    fn inbound_upload_collector_assembles_and_reports_size_mismatch() {
        let mut collector = UploadCollector::new();
        let mut meta = metadata();
        meta.size = 6;
        collector.expect("req-1", 6);
        assert_eq!(
            collector.receive(FileTransferFrame::Begin {
                request_id: "req-1".into(),
                metadata: meta.clone(),
            }),
            UploadEvent::Started {
                request_id: "req-1".into()
            }
        );
        assert_eq!(
            collector.receive(FileTransferFrame::Chunk {
                request_id: "req-1".into(),
                payload: vec![0, 1, 2],
            }),
            UploadEvent::Chunk {
                request_id: "req-1".into(),
                received: 3,
            }
        );
        assert_eq!(
            collector.receive(FileTransferFrame::Chunk {
                request_id: "req-1".into(),
                payload: vec![3, 4, 5],
            }),
            UploadEvent::Chunk {
                request_id: "req-1".into(),
                received: 6,
            }
        );
        assert_eq!(
            collector.receive(FileTransferFrame::End {
                request_id: "req-1".into(),
            }),
            UploadEvent::Completed(CollectedUpload {
                request_id: "req-1".into(),
                metadata: meta,
                bytes: vec![0, 1, 2, 3, 4, 5],
            })
        );
        assert!(!collector.has_pending("req-1"));

        // Mismatched total removes the upload and exposes Paseo's error.
        collector.expect("short", 5);
        collector.receive(FileTransferFrame::Begin {
            request_id: "short".into(),
            metadata: metadata(),
        });
        collector.receive(FileTransferFrame::Chunk {
            request_id: "short".into(),
            payload: vec![1, 2, 3],
        });
        assert_eq!(
            collector.receive(FileTransferFrame::End {
                request_id: "short".into(),
            }),
            UploadEvent::Failed {
                request_id: "short".into(),
                error: "Upload size mismatch: expected 5, received 3.".into(),
            }
        );
        assert!(!collector.has_pending("short"));
    }

    #[test]
    fn inbound_upload_collector_rejects_bad_sequences_and_oversize() {
        let mut collector = UploadCollector::new();
        assert_eq!(
            collector.receive(FileTransferFrame::End {
                request_id: "unknown".into()
            }),
            UploadEvent::Ignored
        );

        collector.expect("req", 2);
        assert_eq!(
            collector.receive(FileTransferFrame::Chunk {
                request_id: "req".into(),
                payload: vec![1],
            }),
            UploadEvent::Failed {
                request_id: "req".into(),
                error: "Upload chunks arrived before file begin.".into(),
            }
        );
        assert!(!collector.has_pending("req"));

        collector.expect("req", 2);
        collector.receive(FileTransferFrame::Begin {
            request_id: "req".into(),
            metadata: metadata(),
        });
        assert_eq!(
            collector.receive(FileTransferFrame::Begin {
                request_id: "req".into(),
                metadata: metadata(),
            }),
            UploadEvent::Failed {
                request_id: "req".into(),
                error: "Upload begin frame repeated.".into(),
            }
        );

        collector.expect("req", 2);
        assert_eq!(
            collector.receive(FileTransferFrame::End {
                request_id: "req".into(),
            }),
            UploadEvent::Failed {
                request_id: "req".into(),
                error: "Upload ended before file begin.".into(),
            }
        );

        collector.expect("req", 2);
        collector.receive(FileTransferFrame::Begin {
            request_id: "req".into(),
            metadata: metadata(),
        });
        assert_eq!(
            collector.receive(FileTransferFrame::Chunk {
                request_id: "req".into(),
                payload: vec![1, 2, 3],
            }),
            UploadEvent::Failed {
                request_id: "req".into(),
                error: "Upload exceeded declared size: expected 2, received 3.".into(),
            }
        );
        assert!(!collector.has_pending("req"));

        assert_eq!(
            collector.receive_encoded(&[OPCODE_FILE_END, 0]),
            UploadEvent::Ignored
        );
    }
}
