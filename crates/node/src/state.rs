//! Everything the node's actor owns (D1): the data, what the node knows
//! about the ring (D8), and a source's freeze during a change (R1, D10b).
//! Synchronous, with no sockets or tasks, so every rule is unit-testable; the
//! actor in `actor.rs` is a thin shell around it.
//!
//! A caller is kept as its `W` (the actor's reply channel; a plain number in
//! tests) whenever its answer has to wait: a parked data command (never
//! applied, only answered later), the SETRING that starts a drop (answered
//! when the drop is done, R2), and coordinator commands that arrive during a
//! drop (run when it is done, R10, M3-G3). So every method that can answer
//! later returns the replies due now, each with its caller.

use std::collections::VecDeque;

use bytes::Bytes;
use mrc_common::command::Command;
use mrc_common::migration;
use mrc_common::refusal;
use mrc_common::resp::Frame;
use mrc_common::ring::{NodeId, Ring, key_position};
use mrc_common::ring_info::RingInfo;
use mrc_common::ring_push::RingPush;
use mrc_common::transfer::{self, Chunk, ChunkLimit, Entry, ExportRequest, ImportRequest};
use tracing::{debug, error, info, warn};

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

/// A source's drop, from `MRC.SETRING E+1` until its keys are gone (section
/// 4, state Dropping). The ring E+1 is installed already.
#[derive(Debug)]
struct Dropping<W> {
    /// The freeze's snapshot: every key that moved away.
    keys: Vec<Bytes>,
    /// How many of `keys` are dropped so far.
    done: usize,
    /// The caller of the SETRING that started the drop: answered when the
    /// drop is done (R2).
    ack: W,
    /// SETRING, PREPARE and IMPORT that arrived meanwhile, in arrival order:
    /// run when the drop is done (R10, M3-G3).
    waiting: VecDeque<(Deferred, W)>,
}

/// A coordinator command that waits for a drop to finish.
#[derive(Debug)]
enum Deferred {
    SetRing(RingPush),
    Prepare(RingPush),
    Import(ImportRequest),
}

impl Deferred {
    /// For logs: never the keys or values (D6b).
    fn name(&self) -> &'static str {
        match self {
            Self::SetRing(_) => "mrc.setring",
            Self::Prepare(_) => "mrc.prepare",
            Self::Import(_) => "mrc.import",
        }
    }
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
    /// `Some` while the node is a source dropping its moved keys.
    dropping: Option<Dropping<W>>,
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
            dropping: None,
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

    /// `MRC.SETRING` from `caller` (D8): install the ring if its epoch is
    /// newer than the node's; an equal or older one changes nothing. Either
    /// way the reply is the node's epoch afterwards. The first one fixes the
    /// node's ID; a later one naming another ID is refused and changes
    /// nothing.
    ///
    /// On a frozen source, only the ring PREPARE gave can be installed
    /// (M3-G4). Installing it ends the freeze: every parked caller is
    /// answered `-MRCMOVED <E+1>` at once, and the node starts dropping the
    /// moved keys; `caller` is answered only when the drop is done (R2).
    /// During a drop, it waits for the drop to finish (R10, M3-G3).
    ///
    /// Returns the replies due now, parked callers first.
    pub fn set_ring(&mut self, push: RingPush, caller: W) -> Vec<(W, Frame)> {
        self.coordinate(Deferred::SetRing(push), caller)
    }

    /// `MRC.PREPARE` from `caller`; see [`Self::prepare_now`]. During a drop,
    /// it waits for the drop to finish (M3-G3).
    pub fn prepare(&mut self, push: RingPush, caller: W) -> Vec<(W, Frame)> {
        self.coordinate(Deferred::Prepare(push), caller)
    }

    /// `MRC.IMPORT` from `caller`; see [`Self::import_now`]. During a drop,
    /// it waits for the drop to finish (M3-G3).
    pub fn import(&mut self, request: ImportRequest, caller: W) -> Vec<(W, Frame)> {
        self.coordinate(Deferred::Import(request), caller)
    }

    /// Whether the node is dropping moved keys: the actor then calls
    /// [`Self::drop_step`] between requests.
    pub fn is_dropping(&self) -> bool {
        self.dropping.is_some()
    }

    /// Drop the next few moved keys: one short actor step (section 4). When
    /// the last is gone, the drop is over: the SETRING that started it is
    /// answered, then whatever waited runs, in arrival order. Returns the
    /// replies due now.
    pub fn drop_step(&mut self) -> Vec<(W, Frame)> {
        let Some(dropping) = &mut self.dropping else {
            return Vec::new();
        };
        let end = dropping
            .keys
            .len()
            .min(dropping.done.saturating_add(transfer::CHUNK_KEYS));
        for key in &dropping.keys[dropping.done..end] {
            self.db.remove(key);
        }
        dropping.done = end;
        if end < dropping.keys.len() {
            return Vec::new();
        }
        let Some(finished) = self.dropping.take() else {
            return Vec::new();
        };
        info!(
            epoch = self.epoch,
            keys = finished.keys.len(),
            waiting = finished.waiting.len(),
            "drop finished"
        );
        let mut replies = vec![(finished.ack, Frame::Integer(self.epoch))];
        for (command, caller) in finished.waiting {
            replies.extend(self.coordinate(command, caller));
        }
        replies
    }

    /// Run a coordinator command now, or keep it until the drop is done.
    fn coordinate(&mut self, command: Deferred, caller: W) -> Vec<(W, Frame)> {
        if let Some(dropping) = &mut self.dropping {
            debug!(command = command.name(), "waiting for the drop to finish");
            dropping.waiting.push_back((command, caller));
            return Vec::new();
        }
        match command {
            Deferred::SetRing(push) => self.install(push, caller),
            Deferred::Prepare(push) => vec![(caller, self.prepare_now(push))],
            Deferred::Import(request) => vec![(caller, self.import_now(request))],
        }
    }

    /// The rules of [`Self::set_ring`], outside a drop.
    fn install(&mut self, push: RingPush, caller: W) -> Vec<(W, Frame)> {
        if let Err(refusal) = self.check_id(push.id()) {
            return vec![(caller, refusal)];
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
            return vec![(caller, Frame::Error(text.into()))];
        }
        let mut replies = Vec::new();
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
                replies.extend(
                    freeze
                        .parked
                        .into_iter()
                        .map(|parked| (parked, refusal::moved(self.epoch))),
                );
                if !freeze.snapshot.is_empty() {
                    info!(
                        epoch = self.epoch,
                        keys = freeze.snapshot.len(),
                        "dropping the moved keys"
                    );
                    self.dropping = Some(Dropping {
                        keys: freeze.snapshot,
                        done: 0,
                        ack: caller,
                        waiting: VecDeque::new(),
                    });
                    return replies;
                }
            }
        }
        replies.push((caller, Frame::Integer(self.epoch)));
        replies
    }

    /// `MRC.PREPARE E+1` (step 1, sources only): freeze every key with
    /// `owns(E,key) && !owns(E+1,key)` and snapshot the existing ones for
    /// EXPORT (R1). The reply is the snapshot's size.
    ///
    /// Guards: only while the node's epoch is below E+1 (R3); the same ring
    /// again while frozen changes nothing and gets the same reply; any other
    /// while frozen is an error (one change at a time).
    fn prepare_now(&mut self, push: RingPush) -> Frame {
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

    /// `MRC.EXPORT E+1 <cursor> <count>` (step 2): the snapshot's entries
    /// from `cursor` on, with their whole current values, within `count` keys
    /// and the shared chunk limits. Read-only, so a repeat gets the same chunk:
    /// the snapshot is fixed and its keys are frozen (section 3).
    ///
    /// Guards: only while frozen for E+1. A list too long to move at all is
    /// an error once it is the next entry (M3-G6), so the coordinator shows it
    /// as stuck.
    pub fn export(&self, request: ExportRequest) -> Frame {
        let freeze = match &self.freeze {
            Some(freeze) if freeze.next.epoch() == request.epoch => freeze,
            _ => {
                warn!(
                    epoch = request.epoch,
                    "export while not frozen for it refused"
                );
                return export_error(format!("not frozen for epoch {}", request.epoch));
            }
        };
        let snapshot = &freeze.snapshot;
        let start = match usize::try_from(request.cursor) {
            Ok(start) if start <= snapshot.len() => start,
            _ => {
                warn!(
                    cursor = request.cursor,
                    keys = snapshot.len(),
                    "export cursor past the end"
                );
                return export_error(format!(
                    "cursor {} is past the end of the snapshot of {} keys",
                    request.cursor,
                    snapshot.len()
                ));
            }
        };
        let mut limit = ChunkLimit::new(request.count);
        let mut entries = Vec::new();
        for (index, key) in snapshot.iter().enumerate().skip(start) {
            let Some(value) = self.db.value(key) else {
                // No command deletes a key, and a frozen key is never applied.
                error!(index, "a snapshot key is gone");
                return export_error(format!("the snapshot key at {index} is gone"));
            };
            if !transfer::is_movable(value) {
                if !entries.is_empty() {
                    break;
                }
                error!(
                    index,
                    items = transfer::value_count(value),
                    "a list too long to move (M3-G6)"
                );
                return export_error(format!(
                    "the key at {index} is a list of {} items; at most {} can move",
                    transfer::value_count(value),
                    transfer::MAX_MOVABLE_LIST
                ));
            }
            let entry = Entry {
                key: key.clone(),
                value: value.clone(),
            };
            if !limit.admit(entry.bytes(), entry.values()) {
                break;
            }
            entries.push(entry);
        }
        let end = start + entries.len();
        let next = if end < snapshot.len() {
            u64::try_from(end).unwrap_or(u64::MAX)
        } else {
            0
        };
        debug!(
            cursor = request.cursor,
            keys = entries.len(),
            next,
            "exported a chunk"
        );
        Chunk { next, entries }.to_frame()
    }

    /// `MRC.IMPORT E+1 <entry>...` (step 3, targets only): store each entry,
    /// overwriting any whole value, with no ownership check. The node still
    /// refuses these keys until it installs E+1 (section 4). The reply is the
    /// number of keys stored.
    ///
    /// Guards: only while the node's epoch is below E+1 (R3), so a late copy
    /// arriving after the flip can never overwrite newer client writes. A
    /// fresh node (epoch 0) accepts it: that is an added node. Never on a
    /// frozen source (M3-G14): a source is never a target in the same change,
    /// so that would be a coordinator bug, shown as stuck.
    fn import_now(&mut self, request: ImportRequest) -> Frame {
        if let Some(freeze) = &self.freeze {
            warn!(
                frozen = freeze.next.epoch(),
                given = request.epoch,
                "import on a frozen source refused (M3-G14)"
            );
            return Frame::Error(
                format!(
                    "ERR mrc.import: the node is a source frozen for epoch {}",
                    freeze.next.epoch()
                )
                .into(),
            );
        }
        if request.epoch <= self.epoch {
            warn!(
                epoch = self.epoch,
                given = request.epoch,
                "late import refused (R3)"
            );
            return Frame::Error(
                format!(
                    "ERR mrc.import: epoch {} is not above the node's epoch {}",
                    request.epoch, self.epoch
                )
                .into(),
            );
        }
        let stored = request.entries.len();
        for entry in request.entries {
            self.db.store(entry.key, entry.value);
        }
        debug!(epoch = request.epoch, keys = stored, "imported a chunk");
        Frame::Integer(i64::try_from(stored).unwrap_or(i64::MAX))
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

fn export_error(reason: String) -> Frame {
    Frame::Error(format!("ERR mrc.export: {reason}").into())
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

    /// A coordinator command's only reply, due at once, to caller 0.
    fn only(replies: Vec<(u32, Frame)>) -> Frame {
        let [(0, reply)] = <[_; 1]>::try_from(replies).expect("exactly one reply") else {
            panic!("a reply to another caller");
        };
        reply
    }

    /// Install a ring on a node with nothing parked and nothing to drop.
    fn setring(node: &mut NodeState<u32>, push: RingPush) -> Frame {
        only(node.set_ring(push, 0))
    }

    fn prep(node: &mut NodeState<u32>, push: RingPush) -> Frame {
        only(node.prepare(push, 0))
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
        assert_eq!(prep(&mut node, push(A, 2, NEW)), Frame::Integer(2));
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
        prep(&mut node, push(A, 2, NEW));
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
        assert_eq!(prep(&mut node, push(A, 2, NEW)), Frame::Integer(1));
        assert_eq!(node.execute(get(&m0), 7), None);
        // Even if a key was created meanwhile elsewhere, the snapshot stays.
        run(&mut node, set(&staying()));
        assert_eq!(prep(&mut node, push(A, 2, NEW)), Frame::Integer(1));
        assert_eq!(node.freeze.as_ref().unwrap().parked, vec![7]);
    }

    #[test]
    fn a_prepare_for_another_ring_while_frozen_is_an_error() {
        let mut node = source(&[&moving(0)]);
        prep(&mut node, push(A, 2, NEW));
        for other in [push(A, 3, NEW), push(A, 2, &[A, C])] {
            let reply = prep(&mut node, other);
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
                prep(&mut node, push(A, epoch, NEW)),
                prepare_err(&format!("epoch {epoch} is not above the node's epoch 2"))
            );
        }
        assert!(node.freeze.is_none());
    }

    #[test]
    fn prepare_needs_a_ring_and_the_nodes_own_id() {
        let mut node = state();
        assert_eq!(
            prep(&mut node, push(A, 2, NEW)),
            prepare_err("the node has no ring yet")
        );
        let mut node = source(&[]);
        assert_eq!(
            prep(&mut node, push(B, 2, NEW)),
            Frame::Error(format!("ERR mrc id is {A}, not {B}").into())
        );
        assert!(node.freeze.is_none());
    }

    #[test]
    fn setring_with_the_prepared_ring_releases_the_parked_callers() {
        let (m0, stay) = (moving(0), staying());
        let mut node = source(&[&m0, &stay]);
        prep(&mut node, push(A, 2, NEW));
        node.execute(rpush(&m0, "x"), 1);
        node.execute(get(&m0), 2);
        // Parked callers at once; the ack (caller 9) once the drop is done.
        assert_eq!(
            node.set_ring(push(A, 2, NEW), 9),
            vec![(1, moved(2)), (2, moved(2))]
        );
        assert!(node.freeze.is_none());
        assert_eq!(node.drop_step(), vec![(9, Frame::Integer(2))]);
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
        prep(&mut node, push(A, 2, NEW));
        node.execute(get(&m0), 1);
        for other in [push(A, 3, NEW), push(A, 2, &[A, C])] {
            let reply = only(node.set_ring(other, 0));
            assert!(
                matches!(&reply, Frame::Error(text) if text.starts_with(b"ERR mrc frozen for epoch 2")),
                "{reply:?}"
            );
        }
        // Equal or older: the usual no-change reply; still frozen.
        assert_eq!(setring(&mut node, push(A, 1, OLD)), Frame::Integer(1));
        assert_eq!(node.snapshot().epoch, 1);
        assert_eq!(node.freeze.as_ref().unwrap().parked, vec![1]);
    }

    // --- EXPORT (step 2, M3-G6) ---

    fn export(node: &NodeState<u32>, epoch: i64, cursor: u64, count: usize) -> Frame {
        node.export(ExportRequest {
            epoch,
            cursor,
            count,
        })
    }

    fn chunk(node: &NodeState<u32>, cursor: u64, count: usize) -> Chunk {
        Chunk::from_frame(&export(node, 2, cursor, count)).unwrap()
    }

    fn export_err(text: &str) -> Frame {
        Frame::Error(format!("ERR mrc.export: {text}").into())
    }

    /// Node A frozen for NEW, holding `moving(0..n)` (strings and lists) and
    /// a staying key.
    fn frozen_with(n: usize) -> (NodeState<u32>, Vec<Entry>) {
        let mut node = source(&[&staying()]);
        let mut expected = Vec::new();
        for i in 0..n {
            let key = moving(i);
            let value = if i % 2 == 0 {
                run(&mut node, set(&key));
                transfer::Value::String(b("v"))
            } else {
                run(&mut node, rpush(&key, "a"));
                run(&mut node, rpush(&key, "b"));
                transfer::Value::List([b("a"), b("b")].into())
            };
            expected.push(Entry {
                key: b(&key),
                value,
            });
        }
        let reply = prep(&mut node, push(A, 2, NEW));
        assert_eq!(reply, Frame::Integer(i64::try_from(n).unwrap()));
        (node, expected)
    }

    fn sorted(mut entries: Vec<Entry>) -> Vec<Entry> {
        entries.sort_by(|x, y| x.key.cmp(&y.key));
        entries
    }

    #[test]
    fn export_walks_the_whole_snapshot_in_chunks() {
        let (node, expected) = frozen_with(7);
        let (mut cursor, mut got, mut chunks) = (0, Vec::new(), 0);
        loop {
            let chunk = chunk(&node, cursor, 3);
            assert!(!chunk.entries.is_empty() && chunk.entries.len() <= 3);
            got.extend(chunk.entries);
            chunks += 1;
            if chunk.next == 0 {
                break;
            }
            cursor = chunk.next;
        }
        assert_eq!(chunks, 3);
        assert_eq!(sorted(got), sorted(expected));
    }

    #[test]
    fn a_repeated_export_gets_the_same_chunk() {
        let (mut node, _) = frozen_with(5);
        let first = export(&node, 2, 2, 2);
        // Other keys change meanwhile; the snapshot does not.
        run(&mut node, set(&staying()));
        assert_eq!(export(&node, 2, 2, 2), first);
        assert_eq!(Chunk::from_frame(&first).unwrap().next, 4);
    }

    #[test]
    fn an_empty_snapshot_exports_one_empty_final_chunk() {
        let (node, _) = frozen_with(0);
        assert_eq!(
            chunk(&node, 0, 256),
            Chunk {
                next: 0,
                entries: vec![]
            }
        );
    }

    #[test]
    fn export_needs_the_freeze_for_its_epoch() {
        let mut node = source(&[&moving(0)]);
        assert_eq!(export(&node, 2, 0, 1), export_err("not frozen for epoch 2"));
        prep(&mut node, push(A, 2, NEW));
        assert_eq!(export(&node, 3, 0, 1), export_err("not frozen for epoch 3"));
        assert_eq!(chunk(&node, 0, 1).entries.len(), 1);
        // Released: the freeze is over.
        node.set_ring(push(A, 2, NEW), 0);
        while node.is_dropping() {
            node.drop_step();
        }
        assert_eq!(export(&node, 2, 0, 1), export_err("not frozen for epoch 2"));
    }

    #[test]
    fn export_refuses_a_cursor_past_the_end() {
        let (node, _) = frozen_with(2);
        assert_eq!(
            chunk(&node, 2, 1),
            Chunk {
                next: 0,
                entries: vec![]
            }
        );
        assert_eq!(
            export(&node, 2, 3, 1),
            export_err("cursor 3 is past the end of the snapshot of 2 keys")
        );
        assert_eq!(
            export(&node, 2, u64::MAX, 1),
            export_err(&format!(
                "cursor {} is past the end of the snapshot of 2 keys",
                u64::MAX
            ))
        );
    }

    #[test]
    fn a_chunk_keeps_to_the_byte_limit_and_a_big_value_goes_alone() {
        let mut node = source(&[]);
        let big = "x".repeat(transfer::CHUNK_BYTES / 2 + 1);
        for i in 0..3 {
            let set = Command::Set {
                key: b(&moving(i)),
                value: b(&big),
            };
            run(&mut node, set);
        }
        prep(&mut node, push(A, 2, NEW));
        let (mut cursor, mut sizes) = (0, Vec::new());
        loop {
            let chunk = chunk(&node, cursor, 256);
            sizes.push(chunk.entries.len());
            if chunk.next == 0 {
                break;
            }
            cursor = chunk.next;
        }
        assert_eq!(sizes, vec![1, 1, 1]);
    }

    #[test]
    fn a_list_too_long_to_move_is_an_error_once_it_is_next_m3_g6() {
        let mut node = source(&[]);
        let (long, short) = (moving(0), moving(1));
        let items = vec![Bytes::new(); transfer::MAX_MOVABLE_LIST + 1];
        let push_all = Command::Push {
            key: b(&long),
            side: Side::Right,
            values: items,
        };
        run(&mut node, push_all);
        run(&mut node, set(&short));
        prep(&mut node, push(A, 2, NEW));
        // Put the long list second, whatever the map's order was.
        let freeze = node.freeze.as_mut().unwrap();
        freeze.snapshot.sort_by_key(|key| *key == b(&long));
        let at = 1;
        let reason = format!(
            "the key at {at} is a list of {} items; at most {} can move",
            transfer::MAX_MOVABLE_LIST + 1,
            transfer::MAX_MOVABLE_LIST
        );
        // As the next entry: an error, every time.
        assert_eq!(export(&node, 2, at, 256), export_err(&reason));
        assert_eq!(export(&node, 2, at, 256), export_err(&reason));
        // Behind another entry, the chunk stops before it.
        let first = chunk(&node, 0, 256);
        assert_eq!((first.entries.len(), first.next), (1, at));
        assert_eq!(first.entries[0].key, b(&short));
    }

    // --- IMPORT (step 3, R3) ---

    fn import(node: &mut NodeState<u32>, epoch: i64, entries: Vec<Entry>) -> Frame {
        only(node.import(ImportRequest { epoch, entries }, 0))
    }

    fn string_entry(key: &str, value: &str) -> Entry {
        Entry {
            key: b(key),
            value: transfer::Value::String(b(value)),
        }
    }

    fn list_entry(key: &str, items: &[&str]) -> Entry {
        Entry {
            key: b(key),
            value: transfer::Value::List(items.iter().map(|item| b(item)).collect()),
        }
    }

    fn lrange(key: &str) -> Command {
        Command::Lrange {
            key: b(key),
            start: 0,
            stop: -1,
        }
    }

    #[test]
    fn a_fresh_node_stores_an_import_and_serves_it_once_it_owns_it() {
        let mut node = NodeState::new(C.into());
        let (s, l) = (moving(0), moving(1));
        let entries = vec![string_entry(&s, "v"), list_entry(&l, &["a", "b"])];
        assert_eq!(import(&mut node, 2, entries), Frame::Integer(2));
        assert_eq!(node.snapshot(), snapshot(None, 0, 2));
        // Stored, but not served: the node owns nothing yet (section 4).
        assert_eq!(run(&mut node, get(&s)), moved(0));
        setring(&mut node, push(C, 2, NEW));
        assert_eq!(run(&mut node, get(&s)), Frame::Bulk(b("v")));
        assert_eq!(
            run(&mut node, lrange(&l)),
            Frame::Array(vec![Frame::Bulk(b("a")), Frame::Bulk(b("b"))])
        );
    }

    #[test]
    fn import_overwrites_whole_values_and_a_repeat_changes_nothing() {
        let mut node = NodeState::new(C.into());
        let (s, l) = (moving(0), moving(1));
        import(
            &mut node,
            2,
            vec![string_entry(&s, "old"), list_entry(&l, &["x", "y", "z"])],
        );
        // The other way round: a list over a string, a string over a list.
        let entries = vec![list_entry(&s, &["a"]), string_entry(&l, "new")];
        assert_eq!(import(&mut node, 2, entries.clone()), Frame::Integer(2));
        assert_eq!(import(&mut node, 2, entries), Frame::Integer(2));
        setring(&mut node, push(C, 2, NEW));
        assert_eq!(
            run(&mut node, lrange(&s)),
            Frame::Array(vec![Frame::Bulk(b("a"))])
        );
        assert_eq!(run(&mut node, get(&l)), Frame::Bulk(b("new")));
        assert_eq!(node.snapshot().keys, 2);
    }

    #[test]
    fn a_late_import_is_refused_and_changes_nothing_r3() {
        let mut node = NodeState::new(C.into());
        setring(&mut node, push(C, 2, NEW));
        let s = moving(0);
        run(&mut node, set(&s));
        for epoch in [1, 2] {
            assert_eq!(
                import(&mut node, epoch, vec![string_entry(&s, "stale")]),
                Frame::Error(
                    format!("ERR mrc.import: epoch {epoch} is not above the node's epoch 2").into()
                )
            );
        }
        assert_eq!(run(&mut node, get(&s)), Frame::Bulk(b("v")));
    }

    #[test]
    fn exported_chunks_imported_on_the_target_give_the_same_data_d10() {
        let (source, expected) = frozen_with(9);
        let mut target = NodeState::new(C.into());
        let mut cursor = 0;
        loop {
            let chunk = chunk(&source, cursor, 4);
            let reply = import(&mut target, 2, chunk.entries.clone());
            assert_eq!(
                reply,
                Frame::Integer(i64::try_from(chunk.entries.len()).unwrap())
            );
            if chunk.next == 0 {
                break;
            }
            cursor = chunk.next;
        }
        setring(&mut target, push(C, 2, NEW));
        for entry in expected {
            let key = String::from_utf8(entry.key.to_vec()).unwrap();
            let reply = match entry.value {
                transfer::Value::String(value) => {
                    assert_eq!(run(&mut target, get(&key)), Frame::Bulk(value));
                    continue;
                }
                transfer::Value::List(items) => {
                    Frame::Array(items.into_iter().map(Frame::Bulk).collect())
                }
            };
            assert_eq!(run(&mut target, lrange(&key)), reply);
        }
    }

    #[test]
    fn a_frozen_source_refuses_any_import_m3_g14() {
        let (m0, stay) = (moving(0), staying());
        let mut node = source(&[&m0, &stay]);
        prep(&mut node, push(A, 2, NEW));
        for epoch in [2, 3] {
            assert_eq!(
                import(
                    &mut node,
                    epoch,
                    vec![string_entry(&stay, "x"), string_entry(&m0, "x")]
                ),
                Frame::Error("ERR mrc.import: the node is a source frozen for epoch 2".into())
            );
        }
        // Nothing changed: same data, same snapshot, same reply to EXPORT.
        assert_eq!(run(&mut node, get(&stay)), Frame::Bulk(b("v")));
        assert_eq!(node.snapshot().keys, 2);
        let exported = chunk(&node, 0, 256);
        assert_eq!(exported.entries, vec![string_entry(&m0, "v")]);
    }

    // --- The drop (step 6: R2, R10, M3-G3) ---

    /// The first `n` keys A gives to C, in one pass.
    fn moving_keys(n: usize) -> Vec<String> {
        let (old, new) = (
            Ring::new(OLD.iter().copied(), 100),
            Ring::new(NEW.iter().copied(), 100),
        );
        (0..)
            .map(|i| format!("m{i}"))
            .filter(|key| migration::is_frozen(&old, &new, A, key.as_bytes()))
            .take(n)
            .collect()
    }

    /// Node A frozen for NEW, holding `n` moving keys and one staying key;
    /// then SETRING NEW from caller 9 starts the drop.
    fn dropping(n: usize) -> (NodeState<u32>, Vec<String>) {
        let keys = moving_keys(n);
        let mut node = source(&[&staying()]);
        for key in &keys {
            run(&mut node, set(key));
        }
        prep(&mut node, push(A, 2, NEW));
        assert_eq!(node.set_ring(push(A, 2, NEW), 9), vec![]);
        assert!(node.is_dropping());
        (node, keys)
    }

    #[test]
    fn the_drop_goes_in_short_steps_and_the_ack_waits_for_its_end_r2() {
        let n = transfer::CHUNK_KEYS * 2 + 10;
        let (mut node, _) = dropping(n);
        assert_eq!(node.snapshot().keys, n + 1);
        assert_eq!(node.drop_step(), vec![]);
        assert_eq!(node.snapshot().keys, n + 1 - transfer::CHUNK_KEYS);
        assert_eq!(node.drop_step(), vec![]);
        assert_eq!(node.drop_step(), vec![(9, Frame::Integer(2))]);
        assert!(!node.is_dropping());
        // Only the staying key is left.
        assert_eq!(node.snapshot(), snapshot(Some(A), 2, 1));
        assert_eq!(node.drop_step(), vec![]);
    }

    #[test]
    fn data_commands_are_served_or_refused_during_the_drop() {
        let (mut node, keys) = dropping(transfer::CHUNK_KEYS * 2);
        node.drop_step();
        // A moved key, dropped yet or not: refused at E+1 (section 4).
        for key in [&keys[0], &keys[keys.len() - 1]] {
            assert_eq!(run(&mut node, get(key)), moved(2));
            assert_eq!(run(&mut node, set(key)), moved(2));
        }
        assert_eq!(run(&mut node, get(&staying())), Frame::Bulk(b("v")));
        assert_eq!(run(&mut node, set(&staying())), Frame::Simple("OK".into()));
    }

    #[test]
    fn a_repeated_setring_during_the_drop_is_answered_after_it_r10() {
        let (mut node, _) = dropping(transfer::CHUNK_KEYS + 1);
        assert_eq!(node.set_ring(push(A, 2, NEW), 10), vec![]);
        assert_eq!(node.set_ring(push(A, 1, OLD), 11), vec![]);
        assert_eq!(node.drop_step(), vec![]);
        assert_eq!(
            node.drop_step(),
            vec![
                (9, Frame::Integer(2)),
                (10, Frame::Integer(2)),
                (11, Frame::Integer(2))
            ]
        );
        assert_eq!(node.snapshot().keys, 1);
    }

    #[test]
    fn an_import_during_the_drop_runs_after_it_and_survives_m3_g3() {
        // H2: the next change moves a key back while it is still being
        // dropped. The import must not be deleted by the old drop.
        let (mut node, keys) = dropping(transfer::CHUNK_KEYS + 1);
        let back = &keys[keys.len() - 1];
        let request = ImportRequest {
            epoch: 3,
            entries: vec![string_entry(back, "new")],
        };
        assert_eq!(node.import(request, 10), vec![]);
        node.drop_step();
        assert_eq!(
            node.drop_step(),
            vec![(9, Frame::Integer(2)), (10, Frame::Integer(1))]
        );
        // It owns the key back at epoch 3: the imported value is there.
        setring(&mut node, push(A, 3, OLD));
        assert_eq!(run(&mut node, get(back)), Frame::Bulk(b("new")));
        assert_eq!(node.snapshot().keys, 2);
    }

    #[test]
    fn a_prepare_during_the_drop_runs_after_it_m3_g3() {
        let (mut node, _) = dropping(1);
        // The next change: C leaves again, A gains keys; a PREPARE to A for
        // a ring where A loses nothing still freezes (an empty snapshot).
        assert_eq!(node.prepare(push(A, 3, &[A, C]), 10), vec![]);
        let replies = node.drop_step();
        assert_eq!(replies[0], (9, Frame::Integer(2)));
        assert_eq!(replies[1].0, 10);
        assert!(matches!(replies[1].1, Frame::Integer(_)));
        assert!(node.freeze.is_some());
    }

    #[test]
    fn a_waiting_command_with_the_wrong_id_is_refused_after_the_drop() {
        let (mut node, _) = dropping(1);
        assert_eq!(node.set_ring(push(B, 3, NEW), 10), vec![]);
        assert_eq!(
            node.drop_step(),
            vec![
                (9, Frame::Integer(2)),
                (
                    10,
                    Frame::Error(format!("ERR mrc id is {A}, not {B}").into())
                )
            ]
        );
    }

    #[test]
    fn with_nothing_to_drop_the_release_is_acked_at_once() {
        let mut node = source(&[&staying()]);
        prep(&mut node, push(A, 2, NEW));
        node.execute(get(&moving(0)), 1);
        assert_eq!(
            node.set_ring(push(A, 2, NEW), 9),
            vec![(1, moved(2)), (9, Frame::Integer(2))]
        );
        assert!(!node.is_dropping());
    }
}
