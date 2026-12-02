//! The reply to `MRC.STATUS` (M1 G12): the cluster's state as the coordinator
//! sees it, `[epoch, [[member, keys], ...], change]`.

use bytes::Bytes;

use crate::resp::Frame;
use crate::ring::NodeId;

/// The cluster's state, for `cluster-ctl status`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterStatus {
    pub epoch: i64,
    pub nodes: Vec<NodeStatus>,
    // TODO(D12): the progress of a membership change. Until then no change
    // can be running, and its place on the wire is always null.
}

/// One member.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeStatus {
    pub addr: NodeId,
    /// How many keys it holds; `None` if it did not answer.
    pub keys: Option<i64>,
}

/// Why a reply to `MRC.STATUS` was refused.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum StatusError {
    #[error("not an [epoch, [[member, keys], ...], change] array")]
    Malformed,
    #[error("error reply: {0}")]
    ErrorReply(String),
}

impl ClusterStatus {
    /// The reply to `MRC.STATUS`.
    pub fn to_frame(&self) -> Frame {
        let nodes = self
            .nodes
            .iter()
            .map(|node| {
                Frame::Array(vec![
                    Frame::Bulk(Bytes::copy_from_slice(node.addr.as_bytes())),
                    node.keys.map_or(Frame::NullBulk, Frame::Integer),
                ])
            })
            .collect();
        Frame::Array(vec![
            Frame::Integer(self.epoch),
            Frame::Array(nodes),
            Frame::NullBulk,
        ])
    }

    /// Read a reply to `MRC.STATUS`, refusing anything malformed.
    pub fn from_frame(frame: &Frame) -> Result<Self, StatusError> {
        if let Frame::Error(text) = frame {
            let text = String::from_utf8_lossy(text).into_owned();
            return Err(StatusError::ErrorReply(text));
        }
        let Frame::Array(items) = frame else {
            return Err(StatusError::Malformed);
        };
        let [Frame::Integer(epoch), Frame::Array(nodes), Frame::NullBulk] = items.as_slice() else {
            return Err(StatusError::Malformed);
        };
        if *epoch < 1 {
            return Err(StatusError::Malformed);
        }
        let nodes = nodes
            .iter()
            .map(NodeStatus::from_frame)
            .collect::<Option<_>>()
            .ok_or(StatusError::Malformed)?;
        Ok(Self {
            epoch: *epoch,
            nodes,
        })
    }
}

impl NodeStatus {
    fn from_frame(frame: &Frame) -> Option<Self> {
        let Frame::Array(items) = frame else {
            return None;
        };
        let [Frame::Bulk(addr), keys] = items.as_slice() else {
            return None;
        };
        let keys = match keys {
            Frame::Integer(keys) if *keys >= 0 => Some(*keys),
            Frame::NullBulk => None,
            _ => return None,
        };
        let addr = std::str::from_utf8(addr).ok()?;
        (!addr.is_empty()).then(|| Self {
            addr: addr.into(),
            keys,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn status() -> ClusterStatus {
        let node = |addr: &str, keys| NodeStatus {
            addr: addr.into(),
            keys,
        };
        ClusterStatus {
            epoch: 3,
            nodes: vec![node("h:1", Some(7)), node("h:2", None)],
        }
    }

    fn bulk(text: &'static str) -> Frame {
        Frame::Bulk(Bytes::from_static(text.as_bytes()))
    }

    #[test]
    fn wire_form_is_pinned_and_round_trips() {
        let frame = Frame::Array(vec![
            Frame::Integer(3),
            Frame::Array(vec![
                Frame::Array(vec![bulk("h:1"), Frame::Integer(7)]),
                Frame::Array(vec![bulk("h:2"), Frame::NullBulk]),
            ]),
            Frame::NullBulk,
        ]);
        assert_eq!(status().to_frame(), frame);
        assert_eq!(ClusterStatus::from_frame(&frame), Ok(status()));
    }

    #[test]
    fn anything_else_is_refused() {
        let int = Frame::Integer;
        let with_node = |node: Vec<Frame>| {
            let nodes = Frame::Array(vec![Frame::Array(node)]);
            Frame::Array(vec![int(1), nodes, Frame::NullBulk])
        };
        let none = || Frame::Array(vec![]);
        for frame in [
            Frame::Simple("OK".into()),
            Frame::NullArray,
            Frame::Array(vec![int(1), none()]),
            Frame::Array(vec![int(0), none(), Frame::NullBulk]),
            Frame::Array(vec![int(1), none(), bulk("x")]),
            Frame::Array(vec![int(1), none(), Frame::NullBulk, int(1)]),
            Frame::Array(vec![bulk("1"), none(), Frame::NullBulk]),
            Frame::Array(vec![
                int(1),
                Frame::Array(vec![bulk("h:1")]),
                Frame::NullBulk,
            ]),
            with_node(vec![bulk("h:1")]),
            with_node(vec![bulk("h:1"), int(-1)]),
            with_node(vec![bulk("h:1"), bulk("7")]),
            with_node(vec![bulk(""), int(7)]),
            with_node(vec![Frame::Bulk(Bytes::from_static(b"\xff")), int(7)]),
            with_node(vec![bulk("h:1"), int(7), int(7)]),
        ] {
            assert_eq!(
                ClusterStatus::from_frame(&frame),
                Err(StatusError::Malformed),
                "{frame:?}"
            );
        }
        assert_eq!(
            ClusterStatus::from_frame(&Frame::Error("ERR no".into())),
            Err(StatusError::ErrorReply("ERR no".into()))
        );
    }
}
