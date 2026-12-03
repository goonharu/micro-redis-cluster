//! A node's refusal, `-MRCMOVED <node-epoch>` (D9b): the only refusal, it
//! always means nothing was applied (D9c), and it never reaches a client
//! (Q11).

use crate::resp::{Frame, parse_integer};

/// The refusal's code. No real Redis error starts with it.
pub const MOVED: &str = "MRCMOVED";

/// The refusal a node at `epoch` sends.
pub fn moved(epoch: i64) -> Frame {
    Frame::Error(format!("{MOVED} {epoch}").into())
}

/// An error reply that starts with [`MOVED`] but is not a well-formed
/// refusal: a bug, to log. It holds the reply's text.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("malformed refusal {0:?}")]
pub struct MalformedRefusal(pub String);

/// Read a node's reply as a refusal: `None` if it is not one, else the node's
/// epoch. Anything that starts with [`MOVED`] counts as a refusal, so that a
/// malformed one is never mistaken for an answer to pass on.
pub fn parse_moved(reply: &Frame) -> Option<Result<i64, MalformedRefusal>> {
    let Frame::Error(text) = reply else {
        return None;
    };
    let rest = text.strip_prefix(MOVED.as_bytes())?;
    let epoch = rest
        .strip_prefix(b" ")
        .and_then(parse_integer)
        .filter(|epoch| *epoch >= 0);
    Some(epoch.ok_or_else(|| MalformedRefusal(String::from_utf8_lossy(text).into_owned())))
}

#[cfg(test)]
mod tests {
    use bytes::{Bytes, BytesMut};
    use tokio_util::codec::{Decoder, Encoder};

    use super::*;
    use crate::resp::{ReplyCodec, RespCodec};

    fn error(text: &'static str) -> Frame {
        Frame::Error(Bytes::from_static(text.as_bytes()))
    }

    #[test]
    fn wire_form_is_pinned() {
        let mut buf = BytesMut::new();
        RespCodec::new().encode(moved(7), &mut buf).unwrap();
        assert_eq!(&buf[..], b"-MRCMOVED 7\r\n");
        let decoded = ReplyCodec::new().decode(&mut buf).unwrap().unwrap();
        assert_eq!(parse_moved(&decoded), Some(Ok(7)));
    }

    #[test]
    fn round_trips_every_epoch_a_node_can_have() {
        // 0: a node with no ring yet refuses everything (D9).
        for epoch in [0, 1, 42, i64::MAX] {
            assert_eq!(parse_moved(&moved(epoch)), Some(Ok(epoch)));
        }
    }

    #[test]
    fn a_malformed_refusal_is_still_a_refusal() {
        for text in [
            "MRCMOVED",
            "MRCMOVED ",
            "MRCMOVED x",
            "MRCMOVED -1",
            "MRCMOVED 01",
            "MRCMOVED +1",
            "MRCMOVED  1",
            "MRCMOVED 1 ",
            "MRCMOVED 1 2",
            "MRCMOVED 9223372036854775808",
            "MRCMOVEDX 1",
        ] {
            assert_eq!(
                parse_moved(&error(text)),
                Some(Err(MalformedRefusal(text.into()))),
                "{text:?}"
            );
        }
    }

    #[test]
    fn other_replies_are_not_refusals() {
        for reply in [
            error("ERR something"),
            error("WRONGTYPE Operation against a key holding the wrong kind of value"),
            // Case matters: this is not ours.
            error("mrcmoved 1"),
            error(" MRCMOVED 1"),
            Frame::Simple("MRCMOVED 1".into()),
            Frame::Bulk(Bytes::from_static(b"MRCMOVED 1")),
            Frame::Integer(1),
            Frame::NullBulk,
            Frame::Array(vec![error("MRCMOVED 1")]),
        ] {
            assert_eq!(parse_moved(&reply), None, "{reply:?}");
        }
    }
}
