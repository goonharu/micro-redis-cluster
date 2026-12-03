//! The reply to `MRC.INFO` (D6d): a process describing itself as
//! Redis-INFO-style `key:value` lines in a bulk string.

use std::fmt::Write;

use crate::resp::{Frame, parse_integer};
use crate::ring::NodeId;
use crate::session::Role;

/// What `MRC.INFO` reports.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Info<'a> {
    pub role: Role,
    /// The advertised address (M1 G9).
    pub addr: &'a str,
    /// Nodes only: the ID fixed by the node's first `MRC.SETRING` (D8), empty
    /// before it (M3 wire formats).
    pub id: Option<&'a str>,
    /// 0 means no ring yet (M1 G10).
    pub epoch: i64,
    /// Number of keys held; nodes only.
    pub keys: Option<usize>,
}

impl Info<'_> {
    /// The reply, including this process's pid (M1 G16).
    pub fn to_frame(&self) -> Frame {
        let mut text = format!("role:{}\r\naddr:{}\r\n", self.role.name(), self.addr);
        // Writing to a String cannot fail.
        if let Some(id) = self.id {
            let _ = write!(text, "id:{id}\r\n");
        }
        let _ = write!(
            text,
            "epoch:{}\r\npid:{}\r\n",
            self.epoch,
            std::process::id()
        );
        if let Some(keys) = self.keys {
            let _ = write!(text, "keys:{keys}\r\n");
        }
        Frame::Bulk(text.into())
    }
}

/// What the coordinator reads from a node's `MRC.INFO`: enough to validate a
/// change (D12d, R4, R9) and to show key counts (D6c).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeInfo {
    /// `None` until the node's first `MRC.SETRING`.
    pub id: Option<NodeId>,
    /// 0 until the node's first `MRC.SETRING`.
    pub epoch: i64,
    pub keys: i64,
}

/// Why a reply to `MRC.INFO` was not read as a node's.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum NodeInfoError {
    #[error("not a node's MRC.INFO reply")]
    Malformed,
    #[error("error reply: {0}")]
    ErrorReply(String),
}

impl NodeInfo {
    /// Read a node's reply to `MRC.INFO`. Each field it needs must appear
    /// exactly once, with a well-formed value; anything else is refused.
    pub fn from_frame(reply: &Frame) -> Result<Self, NodeInfoError> {
        let text = match reply {
            Frame::Bulk(text) => text,
            Frame::Error(text) => {
                let text = String::from_utf8_lossy(text).into_owned();
                return Err(NodeInfoError::ErrorReply(text));
            }
            _ => return Err(NodeInfoError::Malformed),
        };
        let text = std::str::from_utf8(text).map_err(|_| NodeInfoError::Malformed)?;
        let field = |name: &str| {
            let mut values = text
                .split("\r\n")
                .filter_map(|line| line.split_once(':'))
                .filter(|(key, _)| *key == name)
                .map(|(_, value)| value);
            // Exactly one such line.
            let value = values.next()?;
            values.next().is_none().then_some(value)
        };
        let count = |name: &str| {
            field(name)
                .and_then(|value| parse_integer(value.as_bytes()))
                .filter(|n| *n >= 0)
        };
        if field("role") != Some(Role::Node.name()) {
            return Err(NodeInfoError::Malformed);
        }
        let id = field("id").ok_or(NodeInfoError::Malformed)?;
        Ok(Self {
            id: (!id.is_empty()).then(|| id.into()),
            epoch: count("epoch").ok_or(NodeInfoError::Malformed)?,
            keys: count("keys").ok_or(NodeInfoError::Malformed)?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(id: Option<&str>, epoch: i64, keys: usize) -> Frame {
        Info {
            role: Role::Node,
            addr: "[::1]:7001",
            id,
            epoch,
            keys: Some(keys),
        }
        .to_frame()
    }

    #[test]
    fn a_nodes_own_reply_is_read_back() {
        assert_eq!(
            NodeInfo::from_frame(&node(Some(""), 0, 0)),
            Ok(NodeInfo {
                id: None,
                epoch: 0,
                keys: 0
            })
        );
        // An ID holds colons; only the first one separates the field name.
        assert_eq!(
            NodeInfo::from_frame(&node(Some("[::1]:7001"), 7, 3)),
            Ok(NodeInfo {
                id: Some("[::1]:7001".into()),
                epoch: 7,
                keys: 3
            })
        );
    }

    #[test]
    fn other_roles_replies_are_not_a_nodes() {
        for role in [Role::Router, Role::Coordinator] {
            let reply = Info {
                role,
                addr: "h:1",
                id: None,
                epoch: 1,
                keys: None,
            }
            .to_frame();
            assert_eq!(NodeInfo::from_frame(&reply), Err(NodeInfoError::Malformed));
        }
    }

    #[test]
    fn anything_malformed_is_refused() {
        for text in [
            "",
            "id:\r\nepoch:0\r\nkeys:3",
            "role:node\r\nepoch:0\r\nkeys:3",
            "role:node\r\nid:\r\nkeys:3",
            "role:node\r\nid:\r\nepoch:0",
            "role:node\r\nid:\r\nepoch:0\r\nkeys:",
            "role:node\r\nid:\r\nepoch:0\r\nkeys:x",
            "role:node\r\nid:\r\nepoch:0\r\nkeys:-1",
            "role:node\r\nid:\r\nepoch:-1\r\nkeys:0",
            "role:node\r\nid:\r\nepoch:01\r\nkeys:0",
            "role:node\r\nid:\r\nepoch:0\r\nkeys:03",
            "role:node\r\nid:\r\nepoch:0\r\nkeys:1\r\nkeys:2",
            "role:node\r\nid:a:1\r\nid:a:1\r\nepoch:0\r\nkeys:1",
            "role:node\r\nrole:node\r\nid:\r\nepoch:0\r\nkeys:1",
        ] {
            assert_eq!(
                NodeInfo::from_frame(&Frame::Bulk(text.into())),
                Err(NodeInfoError::Malformed),
                "{text:?}"
            );
        }
        for reply in [
            Frame::Simple("role:node\r\nid:\r\nepoch:0\r\nkeys:1".into()),
            Frame::Bulk(b"role:node\r\nid:\xff\r\nepoch:0\r\nkeys:1"[..].into()),
            Frame::NullBulk,
            Frame::Integer(0),
        ] {
            assert_eq!(
                NodeInfo::from_frame(&reply),
                Err(NodeInfoError::Malformed),
                "{reply:?}"
            );
        }
        assert_eq!(
            NodeInfo::from_frame(&Frame::Error("ERR max number of clients reached".into())),
            Err(NodeInfoError::ErrorReply(
                "ERR max number of clients reached".into()
            ))
        );
    }

    #[test]
    fn lines_are_pinned() {
        let pid = std::process::id();
        let mut info = Info {
            role: Role::Node,
            addr: "127.0.0.1:7001",
            id: Some(""),
            epoch: 0,
            keys: Some(3),
        };
        let text = format!(
            "role:node\r\naddr:127.0.0.1:7001\r\nid:\r\nepoch:0\r\npid:{pid}\r\nkeys:3\r\n"
        );
        assert_eq!(info.to_frame(), Frame::Bulk(text.into()));

        info.id = Some("localhost:7001");
        info.epoch = 2;
        let text = format!(
            "role:node\r\naddr:127.0.0.1:7001\r\nid:localhost:7001\r\nepoch:2\r\npid:{pid}\r\nkeys:3\r\n"
        );
        assert_eq!(info.to_frame(), Frame::Bulk(text.into()));

        info.role = Role::Router;
        info.id = None;
        info.epoch = 4;
        info.keys = None;
        let text = format!("role:router\r\naddr:127.0.0.1:7001\r\nepoch:4\r\npid:{pid}\r\n");
        assert_eq!(info.to_frame(), Frame::Bulk(text.into()));
    }
}
