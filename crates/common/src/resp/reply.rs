//! Reply decoding (D1.1): what an internal client reads back from another of
//! our processes. Same size limits and no-panic rules as request decoding.

use bytes::{Buf, Bytes, BytesMut};
use tokio_util::codec::Decoder;

use super::{CodecError, Frame, MAX_ARRAY_LEN, MAX_BULK_LEN, parse_integer};

/// Deepest allowed array nesting (G7). Arrays are decoded with an explicit
/// stack, but a `Frame` is dropped and encoded recursively, so unlimited
/// nesting could overflow the call stack.
const MAX_DEPTH: usize = 8;
/// Longest text of a simple string, error or integer line (G7).
const MAX_LINE: usize = 64 * 1024;
/// Longest text of a `$<len>` / `*<count>` line, as for requests.
const MAX_LENGTH_LINE: usize = 64;
/// Initial capacity for an array's items. Never derived from the declared
/// count (Mini 2 D3j); the vector grows as items arrive.
const INITIAL_ITEMS_CAPACITY: usize = 16;

/// Stateful RESP2 reply decoder. It remembers its progress through a partially
/// received reply, so bytes are never decoded twice.
///
/// After an error the byte stream cannot be resynchronized: drop the
/// connection.
#[derive(Debug, Default)]
pub struct ReplyCodec {
    /// Arrays being received, outermost first.
    open: Vec<OpenArray>,
    /// Declared length of the bulk string being received, if any.
    bulk_len: Option<usize>,
}

/// An array some of whose items are still to come.
#[derive(Debug)]
struct OpenArray {
    len: usize,
    items: Vec<Frame>,
}

/// What one header line turned out to be.
enum Header {
    /// A complete value.
    Value(Frame),
    /// A bulk string whose payload follows.
    Bulk(usize),
    /// An array whose items follow.
    Array(usize),
}

impl ReplyCodec {
    pub fn new() -> Self {
        Self::default()
    }

    /// Put a finished value where it belongs. Returns the whole reply once
    /// nothing is left open.
    fn complete(&mut self, mut frame: Frame) -> Option<Frame> {
        while let Some(mut array) = self.open.pop() {
            array.items.push(frame);
            if array.items.len() < array.len {
                self.open.push(array);
                return None;
            }
            frame = Frame::Array(array.items);
        }
        Some(frame)
    }
}

impl Decoder for ReplyCodec {
    type Item = Frame;
    type Error = CodecError;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Frame>, CodecError> {
        loop {
            let value = if let Some(len) = self.bulk_len {
                // Wait for the bytes to actually arrive; nothing is reserved
                // from the declared length.
                if src.len() < len + 2 {
                    return Ok(None);
                }
                if &src[len..len + 2] != b"\r\n" {
                    return Err(CodecError::protocol("invalid bulk length"));
                }
                let payload = src.split_to(len).freeze();
                src.advance(2);
                self.bulk_len = None;
                Frame::Bulk(payload)
            } else {
                match take_header(src)? {
                    None => return Ok(None),
                    Some(Header::Value(frame)) => frame,
                    Some(Header::Bulk(len)) => {
                        self.bulk_len = Some(len);
                        continue;
                    }
                    Some(Header::Array(_)) if self.open.len() >= MAX_DEPTH => {
                        return Err(CodecError::protocol("reply nested too deeply"));
                    }
                    Some(Header::Array(0)) => Frame::Array(Vec::new()),
                    Some(Header::Array(len)) => {
                        let items = Vec::with_capacity(len.min(INITIAL_ITEMS_CAPACITY));
                        self.open.push(OpenArray { len, items });
                        continue;
                    }
                }
            };
            if let Some(reply) = self.complete(value) {
                return Ok(Some(reply));
            }
        }
    }
}

/// Consume one header line. `Ok(None)` means "need more bytes".
fn take_header(src: &mut BytesMut) -> Result<Option<Header>, CodecError> {
    let Some(&kind) = src.first() else {
        return Ok(None);
    };
    let max = match kind {
        b'+' | b'-' | b':' => MAX_LINE,
        b'$' | b'*' => MAX_LENGTH_LINE,
        other => {
            return Err(CodecError::protocol(format!(
                "unknown reply type '{}'",
                other.escape_ascii()
            )));
        }
    };
    let Some(text) = take_line(src, max)? else {
        return Ok(None);
    };
    let header = match kind {
        b'+' => match String::from_utf8(text.to_vec()) {
            Ok(text) => Header::Value(Frame::Simple(text)),
            Err(_) => return Err(CodecError::protocol("simple string is not UTF-8")),
        },
        b'-' => Header::Value(Frame::Error(text)),
        b':' => match parse_integer(&text) {
            Some(n) => Header::Value(Frame::Integer(n)),
            None => return Err(CodecError::protocol("invalid integer")),
        },
        b'$' => match parse_length(&text, MAX_BULK_LEN, "invalid bulk length")? {
            Some(len) => Header::Bulk(len),
            None => Header::Value(Frame::NullBulk),
        },
        // Only `*` is left: every other byte was refused above.
        _ => match parse_length(&text, MAX_ARRAY_LEN, "invalid multibulk length")? {
            Some(len) => Header::Array(len),
            None => Header::Value(Frame::NullArray),
        },
    };
    Ok(Some(header))
}

/// Parse a declared length: `-1` is null (`Ok(None)`), any other negative or
/// anything over `max` is an error.
fn parse_length(text: &[u8], max: usize, msg: &'static str) -> Result<Option<usize>, CodecError> {
    match parse_integer(text) {
        Some(-1) => Ok(None),
        Some(n) => match usize::try_from(n) {
            Ok(len) if len <= max => Ok(Some(len)),
            _ => Err(CodecError::protocol(msg)),
        },
        None => Err(CodecError::protocol(msg)),
    }
}

/// Consume a line (type byte, at most `max` bytes of text, CRLF) and return
/// its text. `Ok(None)` means "need more bytes". A CR or LF anywhere but the
/// end is malformed.
fn take_line(src: &mut BytesMut, max: usize) -> Result<Option<Bytes>, CodecError> {
    let body = src.get(1..).unwrap_or_default();
    // Look no further than the longest allowed text plus its CR.
    let scanned = &body[..body.len().min(max + 1)];
    let Some(end) = scanned.iter().position(|&b| b == b'\r' || b == b'\n') else {
        if body.len() > max {
            return Err(CodecError::protocol("reply line too long"));
        }
        return Ok(None);
    };
    match (body[end], body.get(end + 1)) {
        (b'\r', None) => return Ok(None),
        (b'\r', Some(b'\n')) => {}
        _ => return Err(CodecError::protocol("malformed line ending")),
    }
    src.advance(1);
    let text = src.split_to(end).freeze();
    src.advance(2);
    Ok(Some(text))
}

#[cfg(test)]
mod tests {
    use tokio_util::codec::Encoder;

    use super::*;
    use crate::resp::RespCodec;

    fn b(s: &str) -> Bytes {
        Bytes::copy_from_slice(s.as_bytes())
    }

    fn decode_all(input: &[u8]) -> Result<Vec<Frame>, CodecError> {
        let mut codec = ReplyCodec::new();
        let mut buf = BytesMut::from(input);
        let mut out = vec![];
        while let Some(frame) = codec.decode(&mut buf)? {
            out.push(frame);
        }
        Ok(out)
    }

    fn one(input: &[u8]) -> Frame {
        let mut frames = decode_all(input).unwrap();
        assert_eq!(frames.len(), 1, "{input:?}");
        frames.remove(0)
    }

    fn protocol_msg(input: &[u8]) -> String {
        match decode_all(input) {
            Err(CodecError::Protocol(m)) => m,
            other => panic!("expected protocol error for {input:?}, got {other:?}"),
        }
    }

    /// Every reply type, nested and back to back.
    fn samples() -> Vec<Frame> {
        vec![
            Frame::Simple("OK".into()),
            Frame::Simple(String::new()),
            Frame::Error(b("ERR no")),
            Frame::Error(Bytes::from_static(b"ERR \xff\xfe")),
            Frame::Integer(0),
            Frame::Integer(i64::MIN),
            Frame::Integer(i64::MAX),
            Frame::Bulk(b("foo")),
            Frame::Bulk(Bytes::new()),
            Frame::Bulk(Bytes::from_static(b"a\r\n\x00\xff$-1\r\n")),
            Frame::NullBulk,
            Frame::NullArray,
            Frame::Array(vec![]),
            Frame::Array(vec![
                Frame::Integer(1),
                Frame::Array(vec![
                    Frame::Bulk(b("k")),
                    Frame::NullBulk,
                    Frame::Array(vec![]),
                ]),
                Frame::NullArray,
                Frame::Error(b("ERR inner")),
                Frame::Simple("x".into()),
            ]),
            Frame::Simple("after".into()),
        ]
    }

    fn encode(frames: &[Frame]) -> BytesMut {
        let mut buf = BytesMut::new();
        for frame in frames {
            RespCodec::new().encode(frame.clone(), &mut buf).unwrap();
        }
        buf
    }

    #[test]
    fn decodes_every_reply_type() {
        assert_eq!(one(b"+OK\r\n"), Frame::Simple("OK".into()));
        assert_eq!(one(b"-ERR x\r\n"), Frame::Error(b("ERR x")));
        assert_eq!(one(b":-7\r\n"), Frame::Integer(-7));
        assert_eq!(one(b"$3\r\nfoo\r\n"), Frame::Bulk(b("foo")));
        assert_eq!(one(b"$0\r\n\r\n"), Frame::Bulk(Bytes::new()));
        assert_eq!(one(b"$-1\r\n"), Frame::NullBulk);
        assert_eq!(one(b"*-1\r\n"), Frame::NullArray);
        assert_eq!(one(b"*0\r\n"), Frame::Array(vec![]));
        assert_eq!(
            one(b"*2\r\n:1\r\n*1\r\n$1\r\nk\r\n"),
            Frame::Array(vec![
                Frame::Integer(1),
                Frame::Array(vec![Frame::Bulk(b("k"))])
            ])
        );
    }

    #[test]
    fn decodes_whatever_our_encoder_writes() {
        assert_eq!(decode_all(&encode(&samples())).unwrap(), samples());
    }

    #[test]
    fn works_when_split_at_every_byte() {
        let input = encode(&samples());
        for split in 0..=input.len() {
            let mut codec = ReplyCodec::new();
            let mut buf = BytesMut::new();
            let mut out = vec![];
            for chunk in [&input[..split], &input[split..]] {
                buf.extend_from_slice(chunk);
                while let Some(frame) = codec.decode(&mut buf).unwrap() {
                    out.push(frame);
                }
            }
            assert_eq!(out, samples(), "split at {split}");
            assert!(buf.is_empty());
        }
    }

    #[test]
    fn works_fed_one_byte_at_a_time() {
        let mut codec = ReplyCodec::new();
        let mut buf = BytesMut::new();
        let mut out = vec![];
        for byte in encode(&samples()) {
            buf.extend_from_slice(&[byte]);
            while let Some(frame) = codec.decode(&mut buf).unwrap() {
                out.push(frame);
            }
        }
        assert_eq!(out, samples());
    }

    #[test]
    fn an_unfinished_reply_is_not_returned() {
        for input in [
            &b""[..],
            b"+OK",
            b"+OK\r",
            b"$3\r\nfoo",
            b"$3\r\nfoo\r",
            b"*2\r\n:1\r\n",
            b"*1\r\n*1\r\n",
        ] {
            assert_eq!(decode_all(input).unwrap(), vec![], "{input:?}");
        }
    }

    #[test]
    fn unknown_types_are_rejected() {
        assert_eq!(protocol_msg(b"PONG\r\n"), "unknown reply type 'P'");
        // RESP3 types are not RESP2.
        assert_eq!(protocol_msg(b"_\r\n"), "unknown reply type '_'");
        assert_eq!(protocol_msg(b"\r\n"), "unknown reply type '\\r'");
        assert_eq!(protocol_msg(b"*1\r\n\xff"), "unknown reply type '\\xff'");
    }

    #[test]
    fn integers_and_lengths_are_strict() {
        for bad in [
            "",
            "abc",
            "+1",
            "01",
            "-0",
            " 1",
            "1.5",
            "9223372036854775808",
        ] {
            assert_eq!(
                protocol_msg(format!(":{bad}\r\n").as_bytes()),
                "invalid integer",
                "{bad:?}"
            );
            assert_eq!(
                protocol_msg(format!("${bad}\r\n").as_bytes()),
                "invalid bulk length",
                "{bad:?}"
            );
            assert_eq!(
                protocol_msg(format!("*{bad}\r\n").as_bytes()),
                "invalid multibulk length",
                "{bad:?}"
            );
        }
        // -1 is null; nothing else below zero means anything.
        assert_eq!(protocol_msg(b"$-2\r\n"), "invalid bulk length");
        assert_eq!(protocol_msg(b"*-2\r\n"), "invalid multibulk length");
    }

    #[test]
    fn size_limits_are_inclusive() {
        assert_eq!(decode_all(b"$536870912\r\n").unwrap(), vec![]);
        assert_eq!(protocol_msg(b"$536870913\r\n"), "invalid bulk length");
        assert_eq!(decode_all(b"*1048576\r\n").unwrap(), vec![]);
        assert_eq!(protocol_msg(b"*1048577\r\n"), "invalid multibulk length");
    }

    #[test]
    fn line_limits_are_inclusive() {
        let longest = "x".repeat(MAX_LINE);
        let line = format!("+{longest}\r\n");
        assert_eq!(one(line.as_bytes()), Frame::Simple(longest.clone()));
        // Also when the CRLF arrives later.
        let mut codec = ReplyCodec::new();
        let mut buf = BytesMut::from(format!("+{longest}").as_bytes());
        assert_eq!(codec.decode(&mut buf).unwrap(), None);
        buf.extend_from_slice(b"\r\n");
        assert_eq!(
            codec.decode(&mut buf).unwrap(),
            Some(Frame::Simple(longest.clone()))
        );

        // One byte more is refused, with or without its CRLF.
        for kind in ["+", "-"] {
            for end in ["", "\r\n"] {
                let line = format!("{kind}{longest}x{end}");
                assert_eq!(protocol_msg(line.as_bytes()), "reply line too long");
            }
        }
        // Length lines keep the short limit.
        let digits = "1".repeat(MAX_LENGTH_LINE + 1);
        assert_eq!(
            protocol_msg(format!("${digits}").as_bytes()),
            "reply line too long"
        );
    }

    #[test]
    fn nesting_is_limited() {
        let nested = |depth: usize, leaf: &str| format!("{}{leaf}", "*1\r\n".repeat(depth));
        let mut expected = Frame::Integer(1);
        for _ in 0..MAX_DEPTH {
            expected = Frame::Array(vec![expected]);
        }
        assert_eq!(one(nested(MAX_DEPTH, ":1\r\n").as_bytes()), expected);

        let msg = "reply nested too deeply";
        assert_eq!(protocol_msg(nested(MAX_DEPTH + 1, "").as_bytes()), msg);
        // An empty array is a level too.
        assert_eq!(protocol_msg(nested(MAX_DEPTH, "*0\r\n").as_bytes()), msg);
        assert_eq!(protocol_msg(nested(100_000, "").as_bytes()), msg);
    }

    #[test]
    fn depth_counts_open_arrays_not_finished_ones() {
        let input = format!("*20\r\n{}", "*1\r\n:1\r\n".repeat(20));
        let Frame::Array(items) = one(input.as_bytes()) else {
            panic!("expected an array");
        };
        assert_eq!(items.len(), 20);
    }

    #[test]
    fn malformed_line_endings_are_rejected() {
        for input in [
            &b"+a\nb\r\n"[..],
            b"+a\rb\r\n",
            b"+a\n",
            b":1\r\r\n",
            b"$3\nfoo\r\n",
        ] {
            assert_eq!(protocol_msg(input), "malformed line ending", "{input:?}");
        }
    }

    #[test]
    fn missing_crlf_after_bulk_is_rejected() {
        assert_eq!(protocol_msg(b"$3\r\nfooXY"), "invalid bulk length");
    }

    #[test]
    fn simple_strings_must_be_utf8() {
        assert_eq!(protocol_msg(b"+\xff\r\n"), "simple string is not UTF-8");
    }

    #[test]
    fn declared_sizes_are_never_preallocated() {
        let mut codec = ReplyCodec::new();
        let mut buf = BytesMut::from(&b"*1048576\r\n*1048576\r\n$536870912\r\nabc"[..]);
        assert_eq!(codec.decode(&mut buf).unwrap(), None);
        for array in &codec.open {
            assert!(array.items.capacity() <= INITIAL_ITEMS_CAPACITY);
        }
        assert!(buf.capacity() < 1024 * 1024);
    }

    #[test]
    fn garbage_never_panics() {
        let mut seed: u64 = 0x9E37_79B9_7F4A_7C15;
        let mut next = || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        let alphabet = b"*$+-:\r\n\r\n0123-abc\x00\xff";
        for _ in 0..20_000 {
            let len = (next() % 40) as usize;
            let input: Vec<u8> = (0..len)
                .map(|_| alphabet[(next() % alphabet.len() as u64) as usize])
                .collect();
            let _ = decode_all(&input);
        }
    }
}
