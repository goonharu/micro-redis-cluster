//! Everything the node's actor owns (D1): the data, what the node knows
//! about the ring (D8), and a source's freeze during a change (R1, D10b).
//! Synchronous, with no sockets or tasks, so every rule is unit-testable; the
//! actor in `actor.rs` is a thin shell around it.
//!
//! A parked request is kept as its caller's `W` (the actor's reply channel;
//! a plain number in tests). It is never applied, only answered later.

use bytes::Bytes;
use mrc_common::command::Command;
use mrc_common::migration;
use mrc_common::refusal;
use mrc_common::resp::Frame;
use mrc_common::ring::{NodeId, Ring, key_position};
use mrc_common::ring_info::RingInfo;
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

/// A source's freeze, from `MRC.PREPARE E+1` until `MRC.SETRING E+1`
/// (MIGRATION.md section 4, state Frozen).
#[derive(Debug)]
struct Freeze<W> {
    /// The ring E+1 the change goes to, as PREPARE gave it.
    next: RingInfo,
    next_ring: Ring,
    /// The moving keys present at PREPARE, in a fixed order: what EXPORT's
    /// cursor walks (R1). Complete, because no key can appear in a frozen
    /// range while frozen.
    snapshot: Vec<Bytes>,
    /// The callers of parked commands, in arrival order (D10b).
    parked: Vec<W>,
}

/// The node's data and its view of the ring.
#[derive(Debug)]
pub struct NodeState<W> {
    db: Db,
    /// The address the node advertises (M1 G9), to warn when the coordinator
    /// knows it by another name (D8, Q8).
    advertise: NodeId,
    /// Fixed by the first `MRC.SETRING`; never changes afterwards (D8).
    id: Option<NodeId>,
    /// 0 means no ring yet: the node owns nothing (D9).
    epoch: i64,
    ring: Ring,
    /// `Some` while the node is a frozen source.
    freeze: Option<Freeze<W>>,
}

impl<W> NodeState<W> {
    /// A fresh, empty node at epoch 0 with no ring and no ID.
    pub fn new(advertise: NodeId) -> Self {
        Self {
            db: Db::new(),
            advertise,
            id: None,
            epoch: 0,
            ring: Ring::new(Vec::<NodeId>::new(), 1),
            freeze: None,
        }
    }

    /// Run a data command from `caller`, from a router or anyone else (D9a,
    /// R6), in one synchronous step:
    /// 1. if the node does not own every key under its current ring, refuse
    ///    the whole command with `-MRCMOVED <epoch>` (a node with no ring
    ///    owns nothing);
    /// 2. else, if any key is frozen, park the whole command: `None`, and
    ///    `caller` is answered when the freeze ends;
    /// 3. else apply it.
    ///
    /// Refused or parked, nothing is applied (D9c, D9d). Otherwise the reply
    /// is returned with its caller.
    pub fn execute(&mut self, command: Command, caller: W) -> Option<(W, Frame)> {
        if let Some(key) = self.first_not_owned(&command) {
            debug!(
                epoch = self.epoch,
                position = key_position(key),
                "refused: key not owned"
            );
            return Some((caller, refusal::moved(self.epoch)));
        }
        if let (Some(id), Some(freeze)) = (&self.id, &mut self.freeze) {
            let frozen = command
                .keys()
                .iter()
                .find(|key| migration::is_frozen(&self.ring, &freeze.next_ring, id, key));
            if let Some(key) = frozen {
                debug!(
                    epoch = freeze.next.epoch(),
                    position = key_position(key),
                    "parked: key frozen"
                );
                freeze.parked.push(caller);
                return None;
            }
        }
        Some((caller, self.db.execute(command)))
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
    ///
    /// On a frozen source, only the ring PREPARE gave can be installed
    /// (M3-G4). Installing it ends the freeze: every parked caller is
    /// returned, to be answered `-MRCMOVED <E+1>` before the reply (MIGRATION.md
    /// section 4).
    pub fn set_ring(&mut self, push: RingPush) -> (Frame, Vec<(W, Frame)>) {
        if let Err(refusal) = self.check_id(push.id()) {
            return (refusal, Vec::new());
        }
        let info = push.ring();
        if info.epoch() > self.epoch
            && let Some(freeze) = &self.freeze
            && freeze.next != *info
        {
            warn!(
                frozen = freeze.next.epoch(),
                given = info.epoch(),
                "ring push while frozen for another ring refused"
            );
            let text = format!(
                "ERR mrc frozen for epoch {}, cannot install epoch {}",
                freeze.next.epoch(),
                info.epoch()
            );
            return (Frame::Error(text.into()), Vec::new());
        }
        let mut released = Vec::new();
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
            if let Some(freeze) = self.freeze.take() {
                info!(
                    epoch = self.epoch,
                    parked = freeze.parked.len(),
                    "freeze ended"
                );
                released = freeze
                    .parked
                    .into_iter()
                    .map(|caller| (caller, refusal::moved(self.epoch)))
                    .collect();
            }
        }
        (Frame::Integer(self.epoch), released)
    }

    /// `MRC.PREPARE E+1` (step 1, sources only): freeze every key with
    /// `owns(E,key) && !owns(E+1,key)` and snapshot the existing ones for
    /// EXPORT (R1). The reply is the snapshot's size.
    ///
    /// Guards: only while the node's epoch is below E+1 (R3); the same ring
    /// again while frozen changes nothing and gets the same reply; any other
    /// while frozen is an error (one change at a time).
    pub fn prepare(&mut self, push: RingPush) -> Frame {
        if let Err(refusal) = self.check_id(push.id()) {
            return refusal;
        }
        let info = push.ring();
        if let Some(freeze) = &self.freeze {
            if freeze.next == *info {
                return snapshot_size(&freeze.snapshot);
            }
            warn!(
                frozen = freeze.next.epoch(),
                given = info.epoch(),
                "prepare for another ring while frozen refused"
            );
            return prepare_error(format!(
                "frozen for epoch {}, not epoch {}",
                freeze.next.epoch(),
                info.epoch()
            ));
        }
        if info.epoch() <= self.epoch {
            warn!(
                epoch = self.epoch,
                given = info.epoch(),
                "late prepare refused (R3)"
            );
            return prepare_error(format!(
                "epoch {} is not above the node's epoch {}",
                info.epoch(),
                self.epoch
            ));
        }
        let Some(id) = &self.id else {
            warn!("prepare before the first ring refused");
            return prepare_error("the node has no ring yet".into());
        };
        let next_ring = info.ring();
        let snapshot: Vec<Bytes> = self
            .db
            .keys()
            .filter(|key| migration::is_frozen(&self.ring, &next_ring, id, key))
            .cloned()
            .collect();
        info!(
            epoch = info.epoch(),
            keys = snapshot.len(),
            "frozen for the next ring"
        );
        let reply = snapshot_size(&snapshot);
        self.freeze = Some(Freeze {
            next: info.clone(),
            next_ring,
            snapshot,
            parked: Vec::new(),
        });
        reply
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

fn snapshot_size(snapshot: &[Bytes]) -> Frame {
    Frame::Integer(i64::try_from(snapshot.len()).unwrap_or(i64::MAX))
}

fn prepare_error(reason: String) -> Frame {
    Frame::Error(format!("ERR mrc.prepare: {reason}").into())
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

    const C: &str = "127.0.0.1:7003";

    fn state() -> NodeState<u32> {
        NodeState::new(A.into())
    }

    /// Install a ring on a node that is not frozen.
    fn setring(node: &mut NodeState<u32>, push: RingPush) -> Frame {
        let (reply, released) = node.set_ring(push);
        assert!(released.is_empty());
        reply
    }

    /// Run a command that is answered at once.
    fn run(node: &mut NodeState<u32>, command: Command) -> Frame {
        node.execute(command, 0).expect("answered at once").1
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
        assert_eq!(setring(&mut node, push(A, 1, &[A, B])), Frame::Integer(1));
        assert_eq!(node.snapshot(), snapshot(Some(A), 1, 0));
        assert_eq!(node.ring, Ring::new([A, B], 100));
    }

    #[test]
    fn only_a_newer_epoch_is_installed_d8() {
        let mut node = state();
        setring(&mut node, push(A, 3, &[A, B]));
        // Equal or older: no change, and the reply is the node's own epoch.
        for epoch in [3, 2, 1] {
            assert_eq!(setring(&mut node, push(A, epoch, &[A])), Frame::Integer(3));
            assert_eq!(node.ring, Ring::new([A, B], 100), "epoch {epoch}");
        }
        assert_eq!(setring(&mut node, push(A, 4, &[A])), Frame::Integer(4));
        assert_eq!(node.ring, Ring::new([A], 100));
        assert_eq!(node.snapshot(), snapshot(Some(A), 4, 0));
    }

    #[test]
    fn a_push_for_another_id_is_refused_and_changes_nothing_d8() {
        let mut node = state();
        setring(&mut node, push(A, 1, &[A, B]));
        for epoch in [1, 2] {
            assert_eq!(
                setring(&mut node, push(B, epoch, &[A, B])),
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
        assert_eq!(setring(&mut node, push(id, 1, &[id])), Frame::Integer(1));
        assert_eq!(node.snapshot(), snapshot(Some(id), 1, 0));
        assert!(matches!(
            setring(&mut node, push(A, 2, &[A])),
            Frame::Error(_)
        ));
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
            assert_eq!(run(&mut node, command), moved(0));
        }
        assert_eq!(node.snapshot().keys, 0);
    }

    #[test]
    fn a_node_serves_the_keys_it_owns_and_refuses_the_others_d9a() {
        let mut node = state();
        setring(&mut node, push(A, 3, &[A, B]));
        let (mine, theirs) = (key_of(A, &[A, B]), key_of(B, &[A, B]));
        assert_eq!(run(&mut node, set(&mine)), Frame::Simple("OK".into()));
        assert_eq!(run(&mut node, set(&theirs)), moved(3));
        assert_eq!(node.snapshot().keys, 1);
    }

    #[test]
    fn a_refused_push_changes_nothing_d9c() {
        let mut node = state();
        setring(&mut node, push(A, 1, &[A, B]));
        let theirs = key_of(B, &[A, B]);
        assert_eq!(run(&mut node, rpush(&theirs, "x")), moved(1));
        assert_eq!(node.snapshot().keys, 0);
        // Even once the key is ours, nothing of the refused push is there.
        setring(&mut node, push(A, 2, &[A]));
        assert_eq!(run(&mut node, llen(&theirs)), Frame::Integer(0));
        assert_eq!(run(&mut node, rpush(&theirs, "y")), Frame::Integer(1));
    }

    #[test]
    fn exists_is_refused_as_a_whole_if_any_key_is_not_owned_d9d() {
        let mut node = state();
        setring(&mut node, push(A, 1, &[A, B]));
        let (mine, theirs) = (key_of(A, &[A, B]), key_of(B, &[A, B]));
        run(&mut node, set(&mine));
        assert_eq!(run(&mut node, exists(&[&mine, &mine])), Frame::Integer(2));
        for keys in [[&mine, &theirs], [&theirs, &mine]] {
            assert_eq!(run(&mut node, exists(&[keys[0], keys[1]])), moved(1));
        }
    }

    #[test]
    fn the_check_uses_the_ring_installed_last_d8() {
        let mut node = state();
        let mine_now = key_of(A, &[A, B]);
        setring(&mut node, push(A, 1, &[A]));
        let moving = key_of(B, &[A, B]);
        assert_eq!(run(&mut node, set(&moving)), Frame::Simple("OK".into()));
        // B joins: the key is B's now, by the node's own ring. (Moving its
        // data is the migration's job, M3 steps 9-12.)
        setring(&mut node, push(A, 2, &[A, B]));
        assert_eq!(run(&mut node, set(&moving)), moved(2));
        assert_eq!(run(&mut node, set(&mine_now)), Frame::Simple("OK".into()));
    }

    // --- PREPARE and the freeze (R1, R3, R6, D10b, M3-G4) ---

    const OLD: &[&str] = &[A, B];
    const NEW: &[&str] = &[A, B, C];

    /// The first key `pick` accepts, given the rings OLD and NEW.
    fn key_where(pick: impl Fn(&Ring, &Ring, &str) -> bool) -> String {
        let (old, new) = (
            Ring::new(OLD.iter().copied(), 100),
            Ring::new(NEW.iter().copied(), 100),
        );
        (0..)
            .map(|i| format!("k{i}"))
            .find(|key| pick(&old, &new, key))
            .unwrap()
    }

    /// A key A gives to C when C joins.
    fn moving(n: usize) -> String {
        let (old, new) = (
            Ring::new(OLD.iter().copied(), 100),
            Ring::new(NEW.iter().copied(), 100),
        );
        (0..)
            .map(|i| format!("m{i}"))
            .filter(|key| migration::is_frozen(&old, &new, A, key.as_bytes()))
            .nth(n)
            .unwrap()
    }

    /// A key A keeps when C joins.
    fn staying() -> String {
        key_where(|old, new, key| {
            migration::owns(old, A, key.as_bytes()) && migration::owns(new, A, key.as_bytes())
        })
    }

    /// A key B owns under both rings.
    fn foreign() -> String {
        key_where(|old, _, key| migration::owns(old, B, key.as_bytes()))
    }

    /// Node A at epoch 1 under OLD, holding `keys`.
    fn source(keys: &[&str]) -> NodeState<u32> {
        let mut node = state();
        setring(&mut node, push(A, 1, OLD));
        for key in keys {
            assert_eq!(run(&mut node, set(key)), Frame::Simple("OK".into()));
        }
        node
    }

    fn get(key: &str) -> Command {
        Command::Get { key: b(key) }
    }

    fn prepare_err(text: &str) -> Frame {
        Frame::Error(format!("ERR mrc.prepare: {text}").into())
    }

    #[test]
    fn prepare_snapshots_the_moving_keys_present_r1() {
        let (m0, m1, stay) = (moving(0), moving(1), staying());
        let mut node = source(&[&m0, &m1, &stay]);
        assert_eq!(node.prepare(push(A, 2, NEW)), Frame::Integer(2));
        let freeze = node.freeze.as_ref().unwrap();
        let mut frozen = freeze.snapshot.clone();
        frozen.sort();
        let mut expected = vec![b(&m0), b(&m1)];
        expected.sort();
        assert_eq!(frozen, expected);
        // Still at epoch 1: PREPARE installs nothing.
        assert_eq!(node.snapshot(), snapshot(Some(A), 1, 3));
    }

    #[test]
    fn a_frozen_source_parks_moving_keys_and_serves_the_rest_r6() {
        let (m0, stay) = (moving(0), staying());
        let mut node = source(&[&m0, &stay]);
        node.prepare(push(A, 2, NEW));
        // Moving: parked, even a read, and even a key created after PREPARE (R1).
        assert_eq!(node.execute(get(&m0), 1), None);
        assert_eq!(node.execute(rpush(&moving(1), "x"), 2), None);
        // Staying: served as usual. Foreign: refused, refusal before parking.
        assert_eq!(run(&mut node, set(&stay)), Frame::Simple("OK".into()));
        assert_eq!(run(&mut node, set(&foreign())), moved(1));
        // EXISTS as a whole: parked if a key is frozen, refused if one is
        // not owned at all (D9d, R6 order).
        assert_eq!(node.execute(exists(&[&stay, &m0]), 3), None);
        assert_eq!(
            node.execute(exists(&[&m0, &foreign()]), 4),
            Some((4, moved(1)))
        );
        assert_eq!(node.freeze.as_ref().unwrap().parked, vec![1, 2, 3]);
        // Nothing parked was applied: moving(1) was never created.
        assert_eq!(node.snapshot().keys, 2);
    }

    #[test]
    fn a_repeated_prepare_changes_nothing_and_gets_the_same_reply() {
        let m0 = moving(0);
        let mut node = source(&[&m0]);
        assert_eq!(node.prepare(push(A, 2, NEW)), Frame::Integer(1));
        assert_eq!(node.execute(get(&m0), 7), None);
        // Even if a key was created meanwhile elsewhere, the snapshot stays.
        run(&mut node, set(&staying()));
        assert_eq!(node.prepare(push(A, 2, NEW)), Frame::Integer(1));
        assert_eq!(node.freeze.as_ref().unwrap().parked, vec![7]);
    }

    #[test]
    fn a_prepare_for_another_ring_while_frozen_is_an_error() {
        let mut node = source(&[&moving(0)]);
        node.prepare(push(A, 2, NEW));
        for other in [push(A, 3, NEW), push(A, 2, &[A, C])] {
            let reply = node.prepare(other);
            assert!(
                matches!(&reply, Frame::Error(text) if text.starts_with(b"ERR mrc.prepare: frozen for epoch 2")),
                "{reply:?}"
            );
        }
        assert_eq!(
            node.freeze.as_ref().unwrap().next,
            push(A, 2, NEW).ring().clone()
        );
    }

    #[test]
    fn a_late_prepare_is_refused_and_changes_nothing_r3() {
        let m0 = moving(0);
        let mut node = source(&[&m0]);
        setring(&mut node, push(A, 2, NEW));
        for epoch in [1, 2] {
            assert_eq!(
                node.prepare(push(A, epoch, NEW)),
                prepare_err(&format!("epoch {epoch} is not above the node's epoch 2"))
            );
        }
        assert!(node.freeze.is_none());
    }

    #[test]
    fn prepare_needs_a_ring_and_the_nodes_own_id() {
        let mut node = state();
        assert_eq!(
            node.prepare(push(A, 2, NEW)),
            prepare_err("the node has no ring yet")
        );
        let mut node = source(&[]);
        assert_eq!(
            node.prepare(push(B, 2, NEW)),
            Frame::Error(format!("ERR mrc id is {A}, not {B}").into())
        );
        assert!(node.freeze.is_none());
    }

    #[test]
    fn setring_with_the_prepared_ring_releases_the_parked_callers() {
        let (m0, stay) = (moving(0), staying());
        let mut node = source(&[&m0, &stay]);
        node.prepare(push(A, 2, NEW));
        node.execute(rpush(&m0, "x"), 1);
        node.execute(get(&m0), 2);
        let (reply, released) = node.set_ring(push(A, 2, NEW));
        assert_eq!(reply, Frame::Integer(2));
        assert_eq!(released, vec![(1, moved(2)), (2, moved(2))]);
        assert!(node.freeze.is_none());
        // The moving key is C's now; the rest is served as usual.
        assert_eq!(run(&mut node, get(&m0)), moved(2));
        assert_eq!(run(&mut node, get(&stay)), Frame::Bulk(b("v")));
        // A repeat changes nothing and releases nothing.
        assert_eq!(setring(&mut node, push(A, 2, NEW)), Frame::Integer(2));
    }

    #[test]
    fn a_frozen_source_refuses_any_other_newer_ring_m3_g4() {
        let m0 = moving(0);
        let mut node = source(&[&m0]);
        node.prepare(push(A, 2, NEW));
        node.execute(get(&m0), 1);
        for other in [push(A, 3, NEW), push(A, 2, &[A, C])] {
            let (reply, released) = node.set_ring(other);
            assert!(
                matches!(&reply, Frame::Error(text) if text.starts_with(b"ERR mrc frozen for epoch 2")),
                "{reply:?}"
            );
            assert!(released.is_empty());
        }
        // Equal or older: the usual no-change reply; still frozen.
        assert_eq!(setring(&mut node, push(A, 1, OLD)), Frame::Integer(1));
        assert_eq!(node.snapshot().epoch, 1);
        assert_eq!(node.freeze.as_ref().unwrap().parked, vec![1]);
    }
}
