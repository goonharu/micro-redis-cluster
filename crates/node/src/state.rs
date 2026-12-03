//! Everything the node's actor owns (D1): the data, and what the node knows
//! about the ring (D8). Synchronous, with no sockets or tasks, so every rule
//! is unit-testable; the actor in `actor.rs` is a thin shell around it.

use bytes::Bytes;
use mrc_common::command::Command;
use mrc_common::migration;
use mrc_common::refusal;
use mrc_common::resp::Frame;
use mrc_common::ring::{NodeId, Ring, key_position};
use mrc_common::ring_push::RingPush;
use tracing::{debug, info, warn};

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

    /// Run a data command, from a router or anyone else, and return its
    /// reply (D9a, R6). In one synchronous step: if the node does not own
    /// every key of the command under its current ring, it refuses the whole
    /// command with `-MRCMOVED <epoch>` and applies nothing (D9c, D9d);
    /// otherwise it applies it. A node with no ring owns nothing.
    pub fn execute(&mut self, command: Command) -> Frame {
        if let Some(key) = self.first_not_owned(&command) {
            debug!(
                epoch = self.epoch,
                position = key_position(key),
                "refused: key not owned"
            );
            return refusal::moved(self.epoch);
        }
        self.db.execute(command)
    }

    /// The first key of `command` this node does not own, if any.
    fn first_not_owned<'c>(&self, command: &'c Command) -> Option<&'c Bytes> {
        let Some(id) = &self.id else {
            return command.keys().first();
        };
        command
            .keys()
            .iter()
            .find(|key| !migration::owns(&self.ring, id, key))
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
    use mrc_common::command::Side;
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

    fn b(text: &str) -> Bytes {
        Bytes::copy_from_slice(text.as_bytes())
    }

    fn set(key: &str) -> Command {
        Command::Set {
            key: b(key),
            value: b("v"),
        }
    }

    fn rpush(key: &str, value: &str) -> Command {
        Command::Push {
            key: b(key),
            side: Side::Right,
            values: vec![b(value)],
        }
    }

    fn exists(keys: &[&str]) -> Command {
        Command::Exists {
            keys: keys.iter().map(|key| b(key)).collect(),
        }
    }

    fn llen(key: &str) -> Command {
        Command::Llen { key: b(key) }
    }

    /// The first key `id` owns in the ring of `members`.
    fn key_of(id: &str, members: &[&str]) -> String {
        let ring = Ring::new(members.iter().copied(), 100);
        (0..)
            .map(|i| format!("k{i}"))
            .find(|key| migration::owns(&ring, id, key.as_bytes()))
            .unwrap()
    }

    fn moved(epoch: i64) -> Frame {
        Frame::Error(format!("MRCMOVED {epoch}").into())
    }

    #[test]
    fn a_node_without_a_ring_refuses_everything_d9() {
        let mut node = state();
        for command in [set("k"), rpush("l", "x"), llen("l"), exists(&["k", "l"])] {
            assert_eq!(node.execute(command), moved(0));
        }
        assert_eq!(node.snapshot().keys, 0);
    }

    #[test]
    fn a_node_serves_the_keys_it_owns_and_refuses_the_others_d9a() {
        let mut node = state();
        node.set_ring(push(A, 3, &[A, B]));
        let (mine, theirs) = (key_of(A, &[A, B]), key_of(B, &[A, B]));
        assert_eq!(node.execute(set(&mine)), Frame::Simple("OK".into()));
        assert_eq!(node.execute(set(&theirs)), moved(3));
        assert_eq!(node.snapshot().keys, 1);
    }

    #[test]
    fn a_refused_push_changes_nothing_d9c() {
        let mut node = state();
        node.set_ring(push(A, 1, &[A, B]));
        let theirs = key_of(B, &[A, B]);
        assert_eq!(node.execute(rpush(&theirs, "x")), moved(1));
        assert_eq!(node.snapshot().keys, 0);
        // Even once the key is ours, nothing of the refused push is there.
        node.set_ring(push(A, 2, &[A]));
        assert_eq!(node.execute(llen(&theirs)), Frame::Integer(0));
        assert_eq!(node.execute(rpush(&theirs, "y")), Frame::Integer(1));
    }

    #[test]
    fn exists_is_refused_as_a_whole_if_any_key_is_not_owned_d9d() {
        let mut node = state();
        node.set_ring(push(A, 1, &[A, B]));
        let (mine, theirs) = (key_of(A, &[A, B]), key_of(B, &[A, B]));
        node.execute(set(&mine));
        assert_eq!(node.execute(exists(&[&mine, &mine])), Frame::Integer(2));
        for keys in [[&mine, &theirs], [&theirs, &mine]] {
            assert_eq!(node.execute(exists(&[keys[0], keys[1]])), moved(1));
        }
    }

    #[test]
    fn the_check_uses_the_ring_installed_last_d8() {
        let mut node = state();
        let mine_now = key_of(A, &[A, B]);
        node.set_ring(push(A, 1, &[A]));
        let moving = key_of(B, &[A, B]);
        assert_eq!(node.execute(set(&moving)), Frame::Simple("OK".into()));
        // B joins: the key is B's now, by the node's own ring. (Moving its
        // data is the migration's job, M3 steps 9-12.)
        node.set_ring(push(A, 2, &[A, B]));
        assert_eq!(node.execute(set(&moving)), moved(2));
        assert_eq!(node.execute(set(&mine_now)), Frame::Simple("OK".into()));
    }
}
