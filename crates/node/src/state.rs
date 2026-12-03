//! Everything the node's actor owns (D1): the data, and what the node knows
//! about the ring (D8). Synchronous, with no sockets or tasks, so every rule
//! is unit-testable; the actor in `actor.rs` is a thin shell around it.

use mrc_common::command::Command;
use mrc_common::resp::Frame;
use mrc_common::ring::{NodeId, Ring};
use mrc_common::ring_push::RingPush;
use tracing::{info, warn};

use crate::db::Db;

/// What `MRC.INFO` reports about the node's state (D6d).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Snapshot {
    /// `None` until the first `MRC.SETRING` fixes it (D8).
    pub id: Option<NodeId>,
    /// 0 until the first `MRC.SETRING`.
    pub epoch: i64,
    pub keys: usize,
}

/// The node's data and its view of the ring.
#[derive(Debug)]
pub struct NodeState {
    db: Db,
    /// The address the node advertises (M1 G9), to warn when the coordinator
    /// knows it by another name (D8, Q8).
    advertise: NodeId,
    /// Fixed by the first `MRC.SETRING`; never changes afterwards (D8).
    id: Option<NodeId>,
    /// 0 means no ring yet: the node owns nothing (D9).
    epoch: i64,
    ring: Ring,
}

impl NodeState {
    /// A fresh, empty node at epoch 0 with no ring and no ID.
    pub fn new(advertise: NodeId) -> Self {
        Self {
            db: Db::new(),
            advertise,
            id: None,
            epoch: 0,
            ring: Ring::new(Vec::<NodeId>::new(), 1),
        }
    }

    /// Run a client's data command and return its reply.
    pub fn execute(&mut self, command: Command) -> Frame {
        self.db.execute(command)
    }

    /// `MRC.SETRING` (D8): install the ring if its epoch is newer than the
    /// node's; an equal or older one changes nothing. Either way the reply is
    /// the node's epoch afterwards. The first one fixes the node's ID; a later
    /// one naming another ID is refused and changes nothing.
    pub fn set_ring(&mut self, push: RingPush) -> Frame {
        if let Err(refusal) = self.check_id(push.id()) {
            return refusal;
        }
        let info = push.ring();
        if info.epoch() > self.epoch {
            if self.id.is_none() {
                if **push.id() != *self.advertise {
                    warn!(
                        id = %push.id(),
                        advertise = %self.advertise,
                        "the coordinator knows this node by another address; using it as the node's ID"
                    );
                }
                self.id = Some(push.id().clone());
            }
            self.epoch = info.epoch();
            self.ring = info.ring();
            info!(
                epoch = info.epoch(),
                vnodes = info.vnodes(),
                members = ?info.members(),
                "ring installed"
            );
        }
        Frame::Integer(self.epoch)
    }

    /// Refuse a push for another node than the one this node already is.
    fn check_id(&self, id: &NodeId) -> Result<(), Frame> {
        match &self.id {
            Some(fixed) if fixed != id => {
                warn!(%fixed, given = %id, "ring push for another node refused");
                Err(Frame::Error(
                    format!("ERR mrc id is {fixed}, not {id}").into(),
                ))
            }
            _ => Ok(()),
        }
    }

    /// What `MRC.INFO` reports.
    pub fn snapshot(&self) -> Snapshot {
        Snapshot {
            id: self.id.clone(),
            epoch: self.epoch,
            keys: self.db.key_count(),
        }
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use mrc_common::ring_info::RingInfo;

    use super::*;

    const A: &str = "127.0.0.1:7001";
    const B: &str = "127.0.0.1:7002";

    fn push(id: &str, epoch: i64, members: &[&str]) -> RingPush {
        let members = members.iter().map(|m| (*m).into()).collect();
        RingPush::new(id.into(), RingInfo::new(epoch, 100, members).unwrap()).unwrap()
    }

    fn state() -> NodeState {
        NodeState::new(A.into())
    }

    fn snapshot(id: Option<&str>, epoch: i64, keys: usize) -> Snapshot {
        Snapshot {
            id: id.map(Into::into),
            epoch,
            keys,
        }
    }

    #[test]
    fn a_fresh_node_has_no_id_and_no_ring() {
        let node = state();
        assert_eq!(node.snapshot(), snapshot(None, 0, 0));
        assert_eq!(node.ring, Ring::new(Vec::<NodeId>::new(), 100));
    }

    #[test]
    fn the_first_setring_installs_the_ring_and_fixes_the_id() {
        let mut node = state();
        assert_eq!(node.set_ring(push(A, 1, &[A, B])), Frame::Integer(1));
        assert_eq!(node.snapshot(), snapshot(Some(A), 1, 0));
        assert_eq!(node.ring, Ring::new([A, B], 100));
    }

    #[test]
    fn only_a_newer_epoch_is_installed_d8() {
        let mut node = state();
        node.set_ring(push(A, 3, &[A, B]));
        // Equal or older: no change, and the reply is the node's own epoch.
        for epoch in [3, 2, 1] {
            assert_eq!(node.set_ring(push(A, epoch, &[A])), Frame::Integer(3));
            assert_eq!(node.ring, Ring::new([A, B], 100), "epoch {epoch}");
        }
        assert_eq!(node.set_ring(push(A, 4, &[A])), Frame::Integer(4));
        assert_eq!(node.ring, Ring::new([A], 100));
        assert_eq!(node.snapshot(), snapshot(Some(A), 4, 0));
    }

    #[test]
    fn a_push_for_another_id_is_refused_and_changes_nothing_d8() {
        let mut node = state();
        node.set_ring(push(A, 1, &[A, B]));
        for epoch in [1, 2] {
            assert_eq!(
                node.set_ring(push(B, epoch, &[A, B])),
                Frame::Error(format!("ERR mrc id is {A}, not {B}").into())
            );
            assert_eq!(node.snapshot(), snapshot(Some(A), 1, 0));
        }
    }

    #[test]
    fn the_coordinators_name_wins_over_advertise_q8() {
        // Known as localhost:7001 though it advertises 127.0.0.1:7001: a
        // warning, and the given ID is used (D4: the add-node string is the
        // ID).
        let mut node = state();
        let id = "localhost:7001";
        assert_eq!(node.set_ring(push(id, 1, &[id])), Frame::Integer(1));
        assert_eq!(node.snapshot(), snapshot(Some(id), 1, 0));
        assert!(matches!(node.set_ring(push(A, 2, &[A])), Frame::Error(_)));
    }

    #[test]
    fn data_commands_are_not_checked_yet() {
        // The ownership check arrives in M3 step 8; until then a node with no
        // ring still serves everything, as in M1.
        let mut node = state();
        let set = Command::Set {
            key: Bytes::from_static(b"k"),
            value: Bytes::from_static(b"v"),
        };
        assert_eq!(node.execute(set), Frame::Simple("OK".into()));
        assert_eq!(node.snapshot().keys, 1);
    }
}
