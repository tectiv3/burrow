//! Chunked framing (`0x31`) above the WebSocket transport.
//!
//! Wire layout matches `packages/protocol/src/frame-transport.ts`: `[0x31,
//! version=1, kind (0 text / 1 binary), flags, payload...]` with flags bit0
//! START, bit1 END, bit2 ENCODED. Burrow negotiates no frame codecs, so any
//! ENCODED frame is a protocol error. Only unencoded chunking is implemented,
//! gated on hello capability `binary_chunking_v1`.

use std::fmt;

pub const OPCODE_CHUNKED_FRAME: u8 = 0x31;
pub const FRAME_TRANSPORT_VERSION: u8 = 1;
pub const HEADER_BYTES: usize = 4;
pub const FLAG_START: u8 = 1;
pub const FLAG_END: u8 = 2;
pub const FLAG_ENCODED: u8 = 4;
const VALID_FLAGS_MASK: u8 = FLAG_START | FLAG_END | FLAG_ENCODED;

/// Direct outbound WebSocket frame budget: logical messages above this are
/// split into `0x31` chunks when the client negotiated chunking.
pub const DIRECT_WEBSOCKET_FRAME_BYTES: usize = 512 * 1024;
/// Largest WebSocket message and logical chunked message accepted.
pub const MAX_WEBSOCKET_MESSAGE_BYTES: usize = 100 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TransportFrame {
    Text(String),
    Binary(Vec<u8>),
}

impl TransportFrame {
    pub fn byte_len(&self) -> usize {
        match self {
            Self::Text(text) => text.len(),
            Self::Binary(bytes) => bytes.len(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FrameTransportError(pub &'static str);

impl fmt::Display for FrameTransportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for FrameTransportError {}

struct Assembly {
    kind: u8,
    bytes: Vec<u8>,
}

/// Connection-scoped inbound reassembly and outbound chunk splitting.
pub struct FrameTransport {
    enabled: bool,
    max_message_bytes: usize,
    assembly: Option<Assembly>,
}

impl FrameTransport {
    pub fn new(enabled: bool) -> Self {
        Self::with_max_message_bytes(enabled, MAX_WEBSOCKET_MESSAGE_BYTES)
    }

    /// Explicit logical message cap, for unit tests that exercise oversize
    /// handling without allocating 100 MiB.
    pub fn with_max_message_bytes(enabled: bool, max_message_bytes: usize) -> Self {
        Self {
            enabled,
            max_message_bytes,
            assembly: None,
        }
    }

    pub fn enabled(&self) -> bool {
        self.enabled
    }

    pub fn set_enabled(&mut self, enabled: bool) {
        self.enabled = enabled;
    }

    pub fn max_message_bytes(&self) -> usize {
        self.max_message_bytes
    }

    pub fn is_assembling(&self) -> bool {
        self.assembly.is_some()
    }

    /// Feeds one physical WebSocket frame. `Ok(None)` means a chunk was
    /// buffered; `Ok(Some(frame))` is the next logical frame to dispatch.
    pub fn receive(
        &mut self,
        frame: TransportFrame,
    ) -> Result<Option<TransportFrame>, FrameTransportError> {
        let bytes = match frame {
            TransportFrame::Text(text) => {
                if self.assembly.is_some() {
                    return Err(FrameTransportError("Interrupted chunked message"));
                }
                return Ok(Some(TransportFrame::Text(text)));
            }
            TransportFrame::Binary(bytes) => bytes,
        };
        if bytes.first() != Some(&OPCODE_CHUNKED_FRAME) {
            if self.assembly.is_some() {
                return Err(FrameTransportError("Interrupted chunked message"));
            }
            return Ok(Some(TransportFrame::Binary(bytes)));
        }
        self.assemble(bytes)
    }

    fn assemble(&mut self, frame: Vec<u8>) -> Result<Option<TransportFrame>, FrameTransportError> {
        if frame.len() <= HEADER_BYTES
            || frame[1] != FRAME_TRANSPORT_VERSION
            || frame[2] > 1
            || (frame[3] & !VALID_FLAGS_MASK) != 0
        {
            return Err(FrameTransportError("Invalid chunk header"));
        }
        let kind = frame[2];
        let flags = frame[3];
        let start = (flags & FLAG_START) != 0;
        let end = (flags & FLAG_END) != 0;
        let encoded = (flags & FLAG_ENCODED) != 0;
        if encoded {
            return Err(FrameTransportError(
                "Encoded frame received without negotiated codec",
            ));
        }
        if !self.enabled {
            return Err(FrameTransportError("Invalid chunk header"));
        }
        if start == self.assembly.is_some() {
            return Err(FrameTransportError("Invalid chunk sequence"));
        }
        if start {
            self.assembly = Some(Assembly {
                kind,
                bytes: Vec::new(),
            });
        }
        let payload = &frame[HEADER_BYTES..];
        let completed = {
            let assembly = self
                .assembly
                .as_mut()
                .expect("assembly is present after sequence check");
            if kind != assembly.kind {
                return Err(FrameTransportError("Chunk kind changed"));
            }
            let next_size = assembly.bytes.len().saturating_add(payload.len());
            if next_size > self.max_message_bytes {
                return Err(FrameTransportError("Logical message too large"));
            }
            if assembly.bytes.capacity() < next_size {
                let growth = next_size
                    .max(assembly.bytes.capacity().saturating_mul(2))
                    .max(16384);
                let target = self.max_message_bytes.min(growth);
                assembly.bytes.reserve(target - assembly.bytes.len());
            }
            assembly.bytes.extend_from_slice(payload);
            end
        };
        if !completed {
            return Ok(None);
        }
        let assembly = self.assembly.take().expect("completed assembly is present");
        if assembly.kind == 0 {
            let text = String::from_utf8(assembly.bytes)
                .map_err(|_| FrameTransportError("Invalid UTF-8 in chunked text"))?;
            Ok(Some(TransportFrame::Text(text)))
        } else {
            Ok(Some(TransportFrame::Binary(assembly.bytes)))
        }
    }

    /// Splits one logical frame into physical frames when chunking is enabled
    /// and the encoded frame exceeds `frame_bytes`. Returns the original frame
    /// unchanged otherwise. Returns `Logical message too large` above the
    /// configured logical message cap.
    pub fn encode_outbound(
        &self,
        frame: TransportFrame,
        frame_bytes: usize,
    ) -> Result<Vec<TransportFrame>, FrameTransportError> {
        if frame_bytes <= HEADER_BYTES {
            return Err(FrameTransportError("Invalid transport frame budget"));
        }
        let byte_len = frame.byte_len();
        if byte_len > self.max_message_bytes {
            return Err(FrameTransportError("Logical message too large"));
        }
        if !self.enabled || byte_len <= frame_bytes {
            return Ok(vec![frame]);
        }
        let (kind, bytes) = match frame {
            TransportFrame::Text(text) => (0u8, text.into_bytes()),
            TransportFrame::Binary(bytes) => (1u8, bytes),
        };
        let capacity = frame_bytes - HEADER_BYTES;
        let mut frames = Vec::new();
        let mut offset = 0;
        while offset < bytes.len() {
            let end = (offset + capacity).min(bytes.len());
            let flags = (if offset == 0 { FLAG_START } else { 0 })
                | (if end == bytes.len() { FLAG_END } else { 0 });
            let mut wire = Vec::with_capacity(HEADER_BYTES + end - offset);
            wire.extend_from_slice(&[OPCODE_CHUNKED_FRAME, FRAME_TRANSPORT_VERSION, kind, flags]);
            wire.extend_from_slice(&bytes[offset..end]);
            frames.push(TransportFrame::Binary(wire));
            offset = end;
        }
        Ok(frames)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn chunk(kind: u8, flags: u8, payload: &[u8]) -> TransportFrame {
        let mut bytes = vec![OPCODE_CHUNKED_FRAME, FRAME_TRANSPORT_VERSION, kind, flags];
        bytes.extend_from_slice(payload);
        TransportFrame::Binary(bytes)
    }

    #[test]
    fn reassembles_split_text_and_binary() {
        let message = "{\"type\":\"ping\",\"pad\":\"".to_string() + &"x".repeat(64) + "\"}";
        let sender = FrameTransport::new(true);
        let frames = sender
            .encode_outbound(TransportFrame::Text(message.clone()), 16)
            .unwrap();
        assert!(frames.len() > 1);
        let mut receiver = FrameTransport::new(true);
        let mut delivered = None;
        for frame in &frames {
            let next = receiver.receive(frame.clone()).unwrap();
            if let Some(next) = next {
                assert!(delivered.is_none());
                delivered = Some(next);
            }
        }
        assert_eq!(delivered, Some(TransportFrame::Text(message)));

        let bytes: Vec<u8> = (0..200).map(|i| (i % 251) as u8).collect();
        let frames = sender
            .encode_outbound(TransportFrame::Binary(bytes.clone()), 32)
            .unwrap();
        assert!(frames.len() > 1);
        let mut receiver = FrameTransport::new(true);
        let mut delivered = None;
        for frame in &frames {
            let next = receiver.receive(frame.clone()).unwrap();
            if let Some(next) = next {
                assert!(delivered.is_none());
                delivered = Some(next);
            }
        }
        assert_eq!(delivered, Some(TransportFrame::Binary(bytes)));
    }

    #[test]
    fn passes_through_direct_frames_and_single_chunk_messages() {
        let mut transport = FrameTransport::new(true);
        assert_eq!(
            transport
                .receive(TransportFrame::Text("hello".into()))
                .unwrap(),
            Some(TransportFrame::Text("hello".into()))
        );
        assert_eq!(
            transport
                .receive(TransportFrame::Binary(vec![0x01, 2, 3]))
                .unwrap(),
            Some(TransportFrame::Binary(vec![0x01, 2, 3]))
        );
        assert_eq!(
            transport
                .receive(chunk(0, FLAG_START | FLAG_END, b"{}"))
                .unwrap(),
            Some(TransportFrame::Text("{}".into()))
        );
        assert_eq!(
            transport
                .receive(chunk(1, FLAG_START | FLAG_END, &[1, 2]))
                .unwrap(),
            Some(TransportFrame::Binary(vec![1, 2]))
        );
    }

    #[test]
    fn rejects_bad_headers_sequence_kind_utf8_and_encoded() {
        let error = |result: Result<Option<TransportFrame>, FrameTransportError>| {
            result.expect_err("must be a protocol error").0
        };
        let mut enabled = FrameTransport::new(true);
        assert_eq!(
            error(enabled.receive(TransportFrame::Binary(vec![0x31, 2, 0, 3, 65]))),
            "Invalid chunk header"
        );
        assert_eq!(
            error(enabled.receive(TransportFrame::Binary(vec![0x31, 1, 2, 3, 65]))),
            "Invalid chunk header"
        );
        assert_eq!(
            error(enabled.receive(chunk(0, 0x08 | FLAG_START | FLAG_END, b"{}"))),
            "Invalid chunk header"
        );
        assert_eq!(
            error(enabled.receive(chunk(0, 0, b"{}"))),
            "Invalid chunk sequence"
        );
        assert_eq!(
            error(enabled.receive(chunk(0, FLAG_END, b"a"))),
            "Invalid chunk sequence"
        );
        let mut encoded = FrameTransport::new(true);
        assert_eq!(
            error(encoded.receive(chunk(0, FLAG_ENCODED | FLAG_START | FLAG_END, b"{}"))),
            "Encoded frame received without negotiated codec"
        );
        let mut disabled = FrameTransport::new(false);
        assert_eq!(
            error(disabled.receive(chunk(0, FLAG_START | FLAG_END, b"{}"))),
            "Invalid chunk header"
        );

        let mut sequence = FrameTransport::new(true);
        assert!(
            sequence
                .receive(chunk(0, FLAG_START, b"a"))
                .unwrap()
                .is_none()
        );
        assert_eq!(
            error(sequence.receive(chunk(0, FLAG_START, b"b"))),
            "Invalid chunk sequence"
        );
        let mut sequence = FrameTransport::new(true);
        assert!(
            sequence
                .receive(chunk(0, FLAG_START, b"a"))
                .unwrap()
                .is_none()
        );
        assert_eq!(
            error(sequence.receive(chunk(1, FLAG_END, b"b"))),
            "Chunk kind changed"
        );

        let mut interrupted = FrameTransport::new(true);
        assert!(
            interrupted
                .receive(chunk(0, FLAG_START, b"a"))
                .unwrap()
                .is_none()
        );
        assert_eq!(
            error(interrupted.receive(TransportFrame::Text("x".into()))),
            "Interrupted chunked message"
        );
        let mut interrupted = FrameTransport::new(true);
        assert!(
            interrupted
                .receive(chunk(1, FLAG_START, b"a"))
                .unwrap()
                .is_none()
        );
        assert_eq!(
            error(interrupted.receive(TransportFrame::Binary(vec![1, 2]))),
            "Interrupted chunked message"
        );

        let mut invalid_text = FrameTransport::new(true);
        assert_eq!(
            error(invalid_text.receive(chunk(0, FLAG_START | FLAG_END, &[0xff]))),
            "Invalid UTF-8 in chunked text"
        );
    }

    #[test]
    fn rejects_logical_messages_over_the_cap() {
        let mut transport = FrameTransport::with_max_message_bytes(true, 8);
        assert!(
            transport
                .receive(chunk(0, FLAG_START, b"1234"))
                .unwrap()
                .is_none()
        );
        assert_eq!(
            transport
                .receive(chunk(0, FLAG_END, b"56789"))
                .expect_err("oversize")
                .0,
            "Logical message too large"
        );
        let sender = FrameTransport::with_max_message_bytes(true, 8);
        assert_eq!(
            sender
                .encode_outbound(TransportFrame::Binary(vec![0; 9]), 8)
                .unwrap_err()
                .0,
            "Logical message too large"
        );
    }

    #[test]
    fn outbound_chunking_respects_enabled_budget_and_flags() {
        let message = "a".repeat(200);
        let disabled = FrameTransport::new(false);
        let frames = disabled
            .encode_outbound(TransportFrame::Text(message.clone()), 64)
            .unwrap();
        assert_eq!(frames, vec![TransportFrame::Text(message.clone())]);

        let enabled = FrameTransport::new(true);
        let small = "x".repeat(16);
        assert_eq!(
            enabled
                .encode_outbound(TransportFrame::Text(small.clone()), 64)
                .unwrap(),
            vec![TransportFrame::Text(small)]
        );

        let frames = enabled
            .encode_outbound(TransportFrame::Text(message.clone()), 64)
            .unwrap();
        assert!(frames.len() > 1);
        for (index, frame) in frames.iter().enumerate() {
            let TransportFrame::Binary(wire) = frame else {
                panic!("chunk must be a binary WebSocket frame");
            };
            assert_eq!(wire[0], OPCODE_CHUNKED_FRAME);
            assert_eq!(wire[1], FRAME_TRANSPORT_VERSION);
            assert_eq!(wire[2], 0, "text kind");
            assert!(wire.len() <= 64);
            let flags = wire[3];
            assert_eq!(flags & FLAG_ENCODED, 0);
            assert_eq!(flags & FLAG_START != 0, index == 0);
            assert_eq!(flags & FLAG_END != 0, index == frames.len() - 1);
        }
        let binary_frames = enabled
            .encode_outbound(TransportFrame::Binary(vec![7; 100]), 32)
            .unwrap();
        assert!(binary_frames.len() > 1);
        let TransportFrame::Binary(first) = &binary_frames[0] else {
            panic!("binary chunks are binary WebSocket frames");
        };
        assert_eq!(first[2], 1, "binary kind");
        assert_eq!(binary_frames.len(), 4);
        assert_eq!(
            enabled
                .encode_outbound(TransportFrame::Text("x".into()), 4)
                .unwrap_err()
                .0,
            "Invalid transport frame budget"
        );
    }
}
