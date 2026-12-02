//! The reply to `MRC.INFO` (D6d): a process describing itself as
//! Redis-INFO-style `key:value` lines in a bulk string.

use std::fmt::Write;

use crate::resp::Frame;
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

#[cfg(test)]
mod tests {
    use super::*;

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
