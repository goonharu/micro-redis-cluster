//! The arguments of `MRC.SETRING` and `MRC.PREPARE` (D8, D10, M3 wire
//! formats): the node's ID, then a ring body.
//!
//! `<id> <epoch> <vnodes> <member>...`
//!
//! Members are sorted and unique, there is at least one (the ring is never
//! empty, D12g), and the ID and every member pass the `--advertise` check, so
//! none can break an `MRC.INFO` line or a log line.

use bytes::Bytes;

use crate::advertise;
use crate::resp::{Frame, parse_integer};
use crate::ring::NodeId;
use crate::ring_info::{RingInfo, RingInfoError};

/// `MRC.SETRING`: install a ring (D8).
pub const SETRING: &str = "MRC.SETRING";
/// `MRC.PREPARE`: freeze for the next ring (D10 step 1).
pub const PREPARE: &str = "MRC.PREPARE";

/// Why ring-push arguments were refused.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RingPushError {
    /// Fewer than `<id> <epoch> <vnodes> <member>`.
    #[error("wrong number of arguments")]
    Arity,
    #[error("epoch is not an integer")]
    EpochNotInteger,
    #[error("vnodes is not an integer")]
    VnodesNotInteger,
    /// The ID or a member is not `host:port`.
    #[error("{0:?} is not a host:port address")]
    Address(String),
    #[error(transparent)]
    Ring(#[from] RingInfoError),
}

impl RingPushError {
    /// The error reply to `command` (e.g. `mrc.setring`, lower case).
    pub fn to_frame(&self, command: &str) -> Frame {
        match self {
            Self::Arity => Frame::Error(
                format!("ERR wrong number of arguments for '{command}' command").into(),
            ),
            other => Frame::Error(format!("ERR mrc bad ring: {other}").into()),
        }
    }
}

/// A ring pushed to the node known as `id`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RingPush {
    id: NodeId,
    ring: RingInfo,
}

impl RingPush {
    /// Refused if the ring has no member, or the ID or a member is not
    /// `host:port`.
    pub fn new(id: NodeId, ring: RingInfo) -> Result<Self, RingPushError> {
        if ring.members().is_empty() {
            return Err(RingPushError::Arity);
        }
        for addr in std::iter::once(&id).chain(ring.members()) {
            check_address(addr)?;
        }
        Ok(Self { id, ring })
    }

    /// The ID the receiving node is known by.
    pub fn id(&self) -> &NodeId {
        &self.id
    }

    pub fn ring(&self) -> &RingInfo {
        &self.ring
    }

    /// The whole command, `command` first (e.g. [`SETRING`]).
    pub fn to_args(&self, command: &'static str) -> Vec<Bytes> {
        let mut args = vec![
            Bytes::from_static(command.as_bytes()),
            Bytes::copy_from_slice(self.id.as_bytes()),
            self.ring.epoch().to_string().into(),
            self.ring.vnodes().to_string().into(),
        ];
        args.extend(
            self.ring
                .members()
                .iter()
                .map(|id| Bytes::copy_from_slice(id.as_bytes())),
        );
        args
    }

    /// Read the arguments after the command's name, refusing anything
    /// [`RingPush::to_args`] cannot produce.
    pub fn parse(args: &[Bytes]) -> Result<Self, RingPushError> {
        let [id, epoch, vnodes, members @ ..] = args else {
            return Err(RingPushError::Arity);
        };
        if members.is_empty() {
            return Err(RingPushError::Arity);
        }
        let id = utf8(id)?;
        let epoch = parse_integer(epoch).ok_or(RingPushError::EpochNotInteger)?;
        let vnodes = parse_integer(vnodes).ok_or(RingPushError::VnodesNotInteger)?;
        let vnodes = u32::try_from(vnodes).map_err(|_| RingInfoError::Vnodes(vnodes))?;
        let members = members.iter().map(utf8).collect::<Result<Vec<_>, _>>()?;
        if !members.is_sorted() {
            return Err(RingInfoError::Unsorted.into());
        }
        let ring = RingInfo::new(epoch, vnodes, members)?;
        Self::new(id, ring)
    }
}

fn utf8(raw: &Bytes) -> Result<NodeId, RingPushError> {
    std::str::from_utf8(raw)
        .map(NodeId::from)
        .map_err(|_| RingInfoError::NotUtf8.into())
}

fn check_address(addr: &str) -> Result<(), RingPushError> {
    match advertise::parse(addr) {
        Ok(_) => Ok(()),
        Err(_) => Err(RingPushError::Address(addr.to_owned())),
    }
}

#[cfg(test)]
mod tests {
    use bytes::BytesMut;
    use tokio_util::codec::{Decoder, Encoder};

    use super::*;
    use crate::resp::RespCodec;

    const A: &str = "127.0.0.1:7001";
    const B: &str = "127.0.0.1:7002";

    fn push(id: &str, epoch: i64, members: &[&str]) -> RingPush {
        let members = members.iter().map(|id| (*id).into()).collect();
        RingPush::new(id.into(), RingInfo::new(epoch, 100, members).unwrap()).unwrap()
    }

    fn args(parts: &[&str]) -> Vec<Bytes> {
        parts
            .iter()
            .map(|p| Bytes::copy_from_slice(p.as_bytes()))
            .collect()
    }

    fn refused(parts: &[&str]) -> RingPushError {
        RingPush::parse(&args(parts)).expect_err("must be refused")
    }

    #[test]
    fn wire_form_is_pinned() {
        // As a request on the wire, exactly as the node's decoder sees it.
        let push = push(B, 2, &[B, A]);
        let frame = Frame::Array(push.to_args(SETRING).into_iter().map(Frame::Bulk).collect());
        let mut buf = BytesMut::new();
        RespCodec::new().encode(frame, &mut buf).unwrap();
        assert_eq!(
            &buf[..],
            b"*6\r\n$11\r\nMRC.SETRING\r\n$14\r\n127.0.0.1:7002\r\n$1\r\n2\r\n$3\r\n100\r\n\
              $14\r\n127.0.0.1:7001\r\n$14\r\n127.0.0.1:7002\r\n"
        );
        let decoded = RespCodec::new().decode(&mut buf).unwrap().unwrap();
        assert_eq!(RingPush::parse(&decoded[1..]), Ok(push));
    }

    #[test]
    fn round_trips_for_both_commands() {
        for command in [SETRING, PREPARE] {
            for push in [
                push(A, 1, &[A]),
                push(B, i64::MAX, &[A, B]),
                // Not a member: a removed node gets the ring that removed it.
                push("[::1]:7009", 3, &[A]),
            ] {
                let args = push.to_args(command);
                assert_eq!(&args[0][..], command.as_bytes());
                assert_eq!(RingPush::parse(&args[1..]), Ok(push));
            }
        }
    }

    #[test]
    fn needs_an_id_epoch_vnodes_and_a_member() {
        for parts in [&[][..], &[A], &[A, "1"], &[A, "1", "100"]] {
            assert_eq!(refused(parts), RingPushError::Arity, "{parts:?}");
        }
        let empty = RingInfo::new(1, 100, Vec::new()).unwrap();
        assert_eq!(RingPush::new(A.into(), empty), Err(RingPushError::Arity));
    }

    #[test]
    fn epoch_and_vnodes_must_be_strict_integers_in_range() {
        for epoch in ["x", "", "+1", "01", "1.0", "9223372036854775808"] {
            assert_eq!(
                refused(&[A, epoch, "100", A]),
                RingPushError::EpochNotInteger,
                "{epoch:?}"
            );
        }
        for epoch in [0, -1] {
            assert_eq!(
                refused(&[A, &epoch.to_string(), "100", A]),
                RingInfoError::Epoch(epoch).into()
            );
        }
        assert_eq!(refused(&[A, "1", "x", A]), RingPushError::VnodesNotInteger);
        // 4294967297 is 1 if truncated to 32 bits.
        for vnodes in [0, -1, 65_537, 4_294_967_297] {
            assert_eq!(
                refused(&[A, "1", &vnodes.to_string(), A]),
                RingInfoError::Vnodes(vnodes).into()
            );
        }
    }

    #[test]
    fn members_must_be_sorted_unique_and_utf8() {
        assert_eq!(
            refused(&[A, "1", "100", B, A]),
            RingInfoError::Unsorted.into()
        );
        assert_eq!(
            refused(&[A, "1", "100", A, A]),
            RingInfoError::DuplicateMember(A.into()).into()
        );
        let mut bad = args(&[A, "1", "100"]);
        bad.push(Bytes::from_static(b"\xff"));
        assert_eq!(RingPush::parse(&bad), Err(RingInfoError::NotUtf8.into()));
        let mut bad = args(&["1", "100", A]);
        bad.insert(0, Bytes::from_static(b"\xff"));
        assert_eq!(RingPush::parse(&bad), Err(RingInfoError::NotUtf8.into()));
    }

    #[test]
    fn the_id_and_members_must_be_host_port() {
        for bad in ["", "host", "host:0", "h:1 ", "h:1\r\nkeys:9"] {
            assert_eq!(
                refused(&[bad, "1", "100", A]),
                RingPushError::Address(bad.into()),
                "{bad:?}"
            );
            if bad.is_empty() {
                // The ring check comes first and names it more precisely.
                assert_eq!(
                    refused(&[A, "1", "100", bad, A]),
                    RingInfoError::EmptyMember.into()
                );
                continue;
            }
            // Sorted, so only the bad member can be refused.
            let mut members = [A, bad];
            members.sort_unstable();
            assert_eq!(
                refused(&[A, "1", "100", members[0], members[1]]),
                RingPushError::Address(bad.into()),
                "{bad:?}"
            );
        }
    }

    #[test]
    fn error_replies() {
        assert_eq!(
            RingPushError::Arity.to_frame("mrc.setring"),
            Frame::Error("ERR wrong number of arguments for 'mrc.setring' command".into())
        );
        assert_eq!(
            RingPushError::EpochNotInteger.to_frame("mrc.prepare"),
            Frame::Error("ERR mrc bad ring: epoch is not an integer".into())
        );
        assert_eq!(
            RingPushError::from(RingInfoError::Unsorted).to_frame("mrc.prepare"),
            Frame::Error("ERR mrc bad ring: members are not sorted".into())
        );
    }
}
