//! The reply to `MRC.INFO` (D6d): a process describing itself as
//! Redis-INFO-style `key:value` lines in a bulk string.

use std::fmt::Write;

use crate::resp::{Frame, parse_integer};
use crate::session::Role;

/// What `MRC.INFO` reports.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Info<'a> {
    pub role: Role,
    /// The advertised address (M1 G9).
    pub addr: &'a str,
    /// 0 means no ring yet (M1 G10).
    pub epoch: i64,
    /// Number of keys held; nodes only.
    pub keys: Option<usize>,
}

impl Info<'_> {
    /// The reply, including this process's pid (M1 G16).
    pub fn to_frame(&self) -> Frame {
        let mut text = format!(
            "role:{}\r\naddr:{}\r\nepoch:{}\r\npid:{}\r\n",
            self.role.name(),
            self.addr,
            self.epoch,
            std::process::id(),
        );
        if let Some(keys) = self.keys {
            // Writing to a String cannot fail.
            let _ = write!(text, "keys:{keys}\r\n");
        }
        Frame::Bulk(text.into())
    }
}

/// The key count in a node's reply to `MRC.INFO`; `None` if it is not a
/// node's well-formed reply.
pub fn node_keys(reply: &Frame) -> Option<i64> {
    let Frame::Bulk(text) = reply else {
        return None;
    };
    let text = std::str::from_utf8(text).ok()?;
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
    if field("role")? != Role::Node.name() {
        return None;
    }
    parse_integer(field("keys")?.as_bytes()).filter(|keys| *keys >= 0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn node_keys_reads_a_nodes_own_reply() {
        let mut info = Info {
            role: Role::Node,
            addr: "[::1]:7001",
            epoch: 0,
            keys: Some(3),
        };
        assert_eq!(node_keys(&info.to_frame()), Some(3));
        info.keys = None;
        assert_eq!(node_keys(&info.to_frame()), None);
        info.role = Role::Router;
        info.keys = Some(3);
        assert_eq!(node_keys(&info.to_frame()), None);
    }

    #[test]
    fn node_keys_refuses_anything_malformed() {
        for text in [
            "",
            "keys:3",
            "role:node\r\nkeys:",
            "role:node\r\nkeys:x",
            "role:node\r\nkeys:-1",
            "role:node\r\nkeys:03",
            "role:node\r\nkeys:1\r\nkeys:2",
            "role:node\r\nrole:node\r\nkeys:1",
        ] {
            assert_eq!(node_keys(&Frame::Bulk(text.into())), None, "{text:?}");
        }
        for reply in [
            Frame::Error("ERR max number of clients reached".into()),
            Frame::Simple("role:node\r\nkeys:1".into()),
            Frame::Bulk(b"role:node\r\nkeys:\xff"[..].into()),
            Frame::NullBulk,
        ] {
            assert_eq!(node_keys(&reply), None, "{reply:?}");
        }
    }

    #[test]
    fn lines_are_pinned() {
        let pid = std::process::id();
        let mut info = Info {
            role: Role::Node,
            addr: "127.0.0.1:7001",
            epoch: 0,
            keys: Some(3),
        };
        let text =
            format!("role:node\r\naddr:127.0.0.1:7001\r\nepoch:0\r\npid:{pid}\r\nkeys:3\r\n");
        assert_eq!(info.to_frame(), Frame::Bulk(text.into()));

        info.role = Role::Router;
        info.epoch = 4;
        info.keys = None;
        let text = format!("role:router\r\naddr:127.0.0.1:7001\r\nepoch:4\r\npid:{pid}\r\n");
        assert_eq!(info.to_frame(), Frame::Bulk(text.into()));
    }
}
