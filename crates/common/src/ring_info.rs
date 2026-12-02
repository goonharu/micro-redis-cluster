//! The ring description a process needs to rebuild the ring (D4), and its
//! form on the wire: the reply to `MRC.RING` (M1 Q1),
//! `[epoch, vnodes, [member, ...]]`.

use std::ops::RangeInclusive;

use bytes::Bytes;

use crate::resp::Frame;
use crate::ring::{NodeId, Ring};

/// Allowed number of virtual nodes per node (G6).
pub const VNODES: RangeInclusive<u32> = 1..=65_536;

/// Why a ring description was refused.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RingInfoError {
    #[error("epoch {0} is out of range")]
    Epoch(i64),
    #[error("vnodes {0} is out of range 1..=65536")]
    Vnodes(i64),
    #[error("a member is empty")]
    EmptyMember,
    #[error("member {0:?} appears twice")]
    DuplicateMember(NodeId),
    #[error("members are not sorted")]
    Unsorted,
    #[error("a member is not UTF-8")]
    NotUtf8,
    #[error("not an [epoch, vnodes, [members]] array")]
    Shape,
    #[error("error reply: {0}")]
    ErrorReply(String),
}

/// A valid ring description: epoch >= 1, vnodes within [`VNODES`], members
/// sorted, unique and non-empty.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RingInfo {
    epoch: i64,
    vnodes: u32,
    members: Vec<NodeId>,
}

impl RingInfo {
    /// `members` in any order; a repeated one is refused (G14).
    pub fn new(epoch: i64, vnodes: u32, mut members: Vec<NodeId>) -> Result<Self, RingInfoError> {
        if epoch < 1 {
            return Err(RingInfoError::Epoch(epoch));
        }
        if !VNODES.contains(&vnodes) {
            return Err(RingInfoError::Vnodes(vnodes.into()));
        }
        members.sort_unstable();
        if members.iter().any(|id| id.is_empty()) {
            return Err(RingInfoError::EmptyMember);
        }
        if let Some(pair) = members.windows(2).find(|pair| pair[0] == pair[1]) {
            return Err(RingInfoError::DuplicateMember(pair[0].clone()));
        }
        Ok(Self {
            epoch,
            vnodes,
            members,
        })
    }

    pub fn epoch(&self) -> i64 {
        self.epoch
    }

    pub fn vnodes(&self) -> u32 {
        self.vnodes
    }

    /// Sorted by id.
    pub fn members(&self) -> &[NodeId] {
        &self.members
    }

    /// Build the ring this describes.
    pub fn ring(&self) -> Ring {
        Ring::new(self.members.iter().cloned(), self.vnodes)
    }

    /// The reply to `MRC.RING`.
    pub fn to_frame(&self) -> Frame {
        let members = self
            .members
            .iter()
            .map(|id| Frame::Bulk(Bytes::copy_from_slice(id.as_bytes())))
            .collect();
        Frame::Array(vec![
            Frame::Integer(self.epoch),
            Frame::Integer(self.vnodes.into()),
            Frame::Array(members),
        ])
    }

    /// Read a reply to `MRC.RING`, refusing anything but exactly what
    /// [`RingInfo::to_frame`] can produce.
    pub fn from_frame(frame: &Frame) -> Result<Self, RingInfoError> {
        let items = match frame {
            Frame::Array(items) => items.as_slice(),
            Frame::Error(text) => {
                let text = String::from_utf8_lossy(text).into_owned();
                return Err(RingInfoError::ErrorReply(text));
            }
            _ => return Err(RingInfoError::Shape),
        };
        let [
            Frame::Integer(epoch),
            Frame::Integer(vnodes),
            Frame::Array(members),
        ] = items
        else {
            return Err(RingInfoError::Shape);
        };
        let members = members
            .iter()
            .map(|member| match member {
                Frame::Bulk(id) => std::str::from_utf8(id)
                    .map(NodeId::from)
                    .map_err(|_| RingInfoError::NotUtf8),
                _ => Err(RingInfoError::Shape),
            })
            .collect::<Result<Vec<_>, _>>()?;
        if !members.is_sorted() {
            return Err(RingInfoError::Unsorted);
        }
        let vnodes = u32::try_from(*vnodes).map_err(|_| RingInfoError::Vnodes(*vnodes))?;
        Self::new(*epoch, vnodes, members)
    }
}

#[cfg(test)]
mod tests {
    use bytes::BytesMut;
    use tokio_util::codec::{Decoder, Encoder};

    use super::*;
    use crate::resp::{ReplyCodec, RespCodec};

    const A: &str = "127.0.0.1:7001";
    const B: &str = "127.0.0.1:7002";

    fn ids(members: &[&str]) -> Vec<NodeId> {
        members.iter().map(|id| (*id).into()).collect()
    }

    fn info(epoch: i64, vnodes: u32, members: &[&str]) -> Result<RingInfo, RingInfoError> {
        RingInfo::new(epoch, vnodes, ids(members))
    }

    fn bulk(text: &'static str) -> Frame {
        Frame::Bulk(Bytes::from_static(text.as_bytes()))
    }

    fn frame(epoch: i64, vnodes: i64, members: Vec<Frame>) -> Frame {
        Frame::Array(vec![
            Frame::Integer(epoch),
            Frame::Integer(vnodes),
            Frame::Array(members),
        ])
    }

    fn refused(frame: Frame) -> RingInfoError {
        RingInfo::from_frame(&frame).expect_err("must be refused")
    }

    #[test]
    fn wire_form_is_pinned() {
        let mut buf = BytesMut::new();
        let info = info(1, 100, &[B, A]).unwrap();
        RespCodec::new().encode(info.to_frame(), &mut buf).unwrap();
        assert_eq!(
            &buf[..],
            b"*3\r\n:1\r\n:100\r\n*2\r\n$14\r\n127.0.0.1:7001\r\n$14\r\n127.0.0.1:7002\r\n"
        );
        let decoded = ReplyCodec::new().decode(&mut buf).unwrap().unwrap();
        assert_eq!(RingInfo::from_frame(&decoded), Ok(info));
    }

    #[test]
    fn round_trips_at_the_limits() {
        for (epoch, vnodes) in [(1, 1), (i64::MAX, 65_536)] {
            for members in [&[][..], &[A], &[A, B], &["é"]] {
                let info = info(epoch, vnodes, members).unwrap();
                assert_eq!(RingInfo::from_frame(&info.to_frame()), Ok(info));
            }
        }
    }

    #[test]
    fn members_are_sorted_and_the_ring_matches() {
        let info = info(7, 100, &[B, A]).unwrap();
        assert_eq!((info.epoch(), info.vnodes()), (7, 100));
        assert_eq!(info.members(), ids(&[A, B]));
        assert_eq!(info.ring(), Ring::new([A, B], 100));
    }

    #[test]
    fn epoch_must_be_at_least_1() {
        for epoch in [0, -1, i64::MIN] {
            assert_eq!(info(epoch, 100, &[A]), Err(RingInfoError::Epoch(epoch)));
            let reply = frame(epoch, 100, vec![bulk(A)]);
            assert_eq!(refused(reply), RingInfoError::Epoch(epoch));
        }
    }

    #[test]
    fn vnodes_must_be_within_bounds_g6() {
        for vnodes in [0, 65_537] {
            assert_eq!(
                info(1, vnodes, &[A]),
                Err(RingInfoError::Vnodes(vnodes.into()))
            );
        }
        // 4294967297 is 1 if truncated to 32 bits.
        for vnodes in [0, -1, 65_537, 4_294_967_297, i64::MAX, i64::MIN] {
            let reply = frame(1, vnodes, vec![bulk(A)]);
            assert_eq!(refused(reply), RingInfoError::Vnodes(vnodes));
        }
    }

    #[test]
    fn members_must_be_unique_and_non_empty_utf8() {
        let duplicate = RingInfoError::DuplicateMember(A.into());
        assert_eq!(info(1, 100, &[A, B, A]), Err(duplicate.clone()));
        assert_eq!(refused(frame(1, 100, vec![bulk(A), bulk(A)])), duplicate);
        assert_eq!(info(1, 100, &[A, ""]), Err(RingInfoError::EmptyMember));
        assert_eq!(
            refused(frame(1, 100, vec![bulk(""), bulk(A)])),
            RingInfoError::EmptyMember
        );
        let bytes = Frame::Bulk(Bytes::from_static(b"\xff"));
        assert_eq!(refused(frame(1, 100, vec![bytes])), RingInfoError::NotUtf8);
    }

    #[test]
    fn a_reply_must_list_members_in_order() {
        assert_eq!(
            refused(frame(1, 100, vec![bulk(B), bulk(A)])),
            RingInfoError::Unsorted
        );
    }

    #[test]
    fn any_other_shape_is_refused() {
        let int = Frame::Integer;
        let list = || Frame::Array(vec![bulk(A)]);
        for reply in [
            Frame::Simple("OK".into()),
            int(1),
            bulk("x"),
            Frame::NullBulk,
            Frame::NullArray,
            Frame::Array(vec![]),
            Frame::Array(vec![int(1), int(100)]),
            Frame::Array(vec![int(1), int(100), list(), int(1)]),
            Frame::Array(vec![bulk("1"), int(100), list()]),
            Frame::Array(vec![int(1), bulk("100"), list()]),
            Frame::Array(vec![int(1), int(100), bulk(A)]),
            Frame::Array(vec![int(1), int(100), Frame::NullArray]),
            Frame::Array(vec![list(), int(1), int(100)]),
            frame(1, 100, vec![Frame::Simple(A.into())]),
            frame(1, 100, vec![bulk(A), Frame::NullBulk]),
            frame(1, 100, vec![list()]),
        ] {
            assert_eq!(refused(reply.clone()), RingInfoError::Shape, "{reply:?}");
        }
    }

    #[test]
    fn an_error_reply_is_reported_with_its_text() {
        let reply = Frame::Error(Bytes::from_static(b"ERR \xff no"));
        assert_eq!(
            refused(reply),
            RingInfoError::ErrorReply("ERR \u{fffd} no".into())
        );
    }
}
