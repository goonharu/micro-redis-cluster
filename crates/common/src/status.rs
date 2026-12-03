//! The reply to `MRC.STATUS` (M1 G12, D12f): the cluster's state as the
//! coordinator sees it, `[epoch, [[member, keys|null]...], change|null,
//! last|null]`, with
//! - `change = [op, addr, phase, stuck|null, [source...], [target...],
//!   copied, frozen, elapsed_ms]`, the change in progress;
//! - `last = [op, addr, "finished"|"refused", reason|null, elapsed_ms]`, how
//!   the last one ended.

use std::fmt;

use bytes::Bytes;

use crate::resp::Frame;
use crate::ring::NodeId;

/// The cluster's state, for `cluster-ctl status`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterStatus {
    pub epoch: i64,
    pub nodes: Vec<NodeStatus>,
    /// The change in progress, if any.
    pub change: Option<Change>,
    /// How the last change ended, if there was one.
    pub last: Option<LastChange>,
}

/// One member.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeStatus {
    pub addr: NodeId,
    /// How many keys it holds; `None` if it did not answer.
    pub keys: Option<i64>,
}

/// A membership change.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Op {
    AddNode,
    RemoveNode,
}

impl Op {
    /// As on the wire and on screen.
    pub fn name(self) -> &'static str {
        match self {
            Self::AddNode => "add-node",
            Self::RemoveNode => "remove-node",
        }
    }

    fn parse(text: &[u8]) -> Option<Self> {
        [Self::AddNode, Self::RemoveNode]
            .into_iter()
            .find(|op| op.name().as_bytes() == text)
    }
}

impl fmt::Display for Op {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// Where a change is (D12a): the coordinator's state while it runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    Validating,
    Preparing,
    Copying,
    InstallingTargets,
    Publishing,
    ReleasingSources,
    InstallingOthers,
}

impl Phase {
    const ALL: [Self; 7] = [
        Self::Validating,
        Self::Preparing,
        Self::Copying,
        Self::InstallingTargets,
        Self::Publishing,
        Self::ReleasingSources,
        Self::InstallingOthers,
    ];

    /// As on the wire and on screen: the D12a name.
    pub fn name(self) -> &'static str {
        match self {
            Self::Validating => "Validating",
            Self::Preparing => "Preparing",
            Self::Copying => "Copying",
            Self::InstallingTargets => "InstallingTargets",
            Self::Publishing => "Publishing",
            Self::ReleasingSources => "ReleasingSources",
            Self::InstallingOthers => "InstallingOthers",
        }
    }

    fn parse(text: &[u8]) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|phase| phase.name().as_bytes() == text)
    }
}

impl fmt::Display for Phase {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// The change in progress (D12f).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Change {
    pub op: Op,
    /// The node being added or removed.
    pub addr: NodeId,
    pub phase: Phase,
    /// Why the current step keeps failing, if it does (R4).
    pub stuck: Option<String>,
    pub sources: Vec<NodeId>,
    pub targets: Vec<NodeId>,
    /// Keys imported so far.
    pub copied: u64,
    /// Keys frozen: the sum of the sources' snapshot sizes (PREPARE acks).
    pub frozen: u64,
    pub elapsed_ms: u64,
}

/// How a change ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    Finished,
    /// Refused at validation, with the reason given to cluster-ctl.
    Refused(String),
}

/// The last change that ended (D12f).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LastChange {
    pub op: Op,
    pub addr: NodeId,
    pub outcome: Outcome,
    pub elapsed_ms: u64,
}

/// Why a reply to `MRC.STATUS` was refused.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum StatusError {
    #[error("not an [epoch, [[member, keys], ...], change, last] array")]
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
                    bulk(&node.addr),
                    node.keys.map_or(Frame::NullBulk, Frame::Integer),
                ])
            })
            .collect();
        Frame::Array(vec![
            Frame::Integer(self.epoch),
            Frame::Array(nodes),
            self.change
                .as_ref()
                .map_or(Frame::NullBulk, Change::to_frame),
            self.last
                .as_ref()
                .map_or(Frame::NullBulk, LastChange::to_frame),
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
        let [Frame::Integer(epoch), Frame::Array(nodes), change, last] = items.as_slice() else {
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
        let change = nullable(change, Change::from_frame).ok_or(StatusError::Malformed)?;
        let last = nullable(last, LastChange::from_frame).ok_or(StatusError::Malformed)?;
        Ok(Self {
            epoch: *epoch,
            nodes,
            change,
            last,
        })
    }
}

impl NodeStatus {
    fn from_frame(frame: &Frame) -> Option<Self> {
        let Frame::Array(items) = frame else {
            return None;
        };
        let [addr, keys] = items.as_slice() else {
            return None;
        };
        let keys = match keys {
            Frame::Integer(keys) if *keys >= 0 => Some(*keys),
            Frame::NullBulk => None,
            _ => return None,
        };
        Some(Self {
            addr: node_id(addr)?,
            keys,
        })
    }
}

impl Change {
    fn to_frame(&self) -> Frame {
        Frame::Array(vec![
            bulk(self.op.name()),
            bulk(&self.addr),
            bulk(self.phase.name()),
            self.stuck.as_deref().map_or(Frame::NullBulk, bulk),
            Frame::Array(self.sources.iter().map(|id| bulk(id)).collect()),
            Frame::Array(self.targets.iter().map(|id| bulk(id)).collect()),
            count(self.copied),
            count(self.frozen),
            count(self.elapsed_ms),
        ])
    }

    fn from_frame(frame: &Frame) -> Option<Self> {
        let Frame::Array(items) = frame else {
            return None;
        };
        let [
            Frame::Bulk(op),
            addr,
            Frame::Bulk(phase),
            stuck,
            Frame::Array(sources),
            Frame::Array(targets),
            copied,
            frozen,
            elapsed_ms,
        ] = items.as_slice()
        else {
            return None;
        };
        Some(Self {
            op: Op::parse(op)?,
            addr: node_id(addr)?,
            phase: Phase::parse(phase)?,
            stuck: nullable(stuck, text)?,
            sources: sources.iter().map(node_id).collect::<Option<_>>()?,
            targets: targets.iter().map(node_id).collect::<Option<_>>()?,
            copied: parse_count(copied)?,
            frozen: parse_count(frozen)?,
            elapsed_ms: parse_count(elapsed_ms)?,
        })
    }
}

const FINISHED: &str = "finished";
const REFUSED: &str = "refused";

impl LastChange {
    fn to_frame(&self) -> Frame {
        let (result, reason) = match &self.outcome {
            Outcome::Finished => (FINISHED, Frame::NullBulk),
            Outcome::Refused(reason) => (REFUSED, bulk(reason)),
        };
        Frame::Array(vec![
            bulk(self.op.name()),
            bulk(&self.addr),
            bulk(result),
            reason,
            count(self.elapsed_ms),
        ])
    }

    fn from_frame(frame: &Frame) -> Option<Self> {
        let Frame::Array(items) = frame else {
            return None;
        };
        let [
            Frame::Bulk(op),
            addr,
            Frame::Bulk(result),
            reason,
            elapsed_ms,
        ] = items.as_slice()
        else {
            return None;
        };
        // A refusal always has a reason; a finished change never does.
        let outcome = match (&result[..], reason) {
            (b"finished", Frame::NullBulk) => Outcome::Finished,
            (b"refused", reason) => Outcome::Refused(text(reason)?),
            _ => return None,
        };
        Some(Self {
            op: Op::parse(op)?,
            addr: node_id(addr)?,
            outcome,
            elapsed_ms: parse_count(elapsed_ms)?,
        })
    }
}

fn bulk(text: &str) -> Frame {
    Frame::Bulk(Bytes::copy_from_slice(text.as_bytes()))
}

fn count(n: u64) -> Frame {
    Frame::Integer(i64::try_from(n).unwrap_or(i64::MAX))
}

fn parse_count(frame: &Frame) -> Option<u64> {
    match frame {
        Frame::Integer(n) => u64::try_from(*n).ok(),
        _ => None,
    }
}

/// Null, or what `parse` makes of the frame. `None` if `parse` refuses it.
fn nullable<T>(frame: &Frame, parse: impl Fn(&Frame) -> Option<T>) -> Option<Option<T>> {
    match frame {
        Frame::NullBulk => Some(None),
        frame => parse(frame).map(Some),
    }
}

/// A UTF-8 bulk string.
fn text(frame: &Frame) -> Option<String> {
    let Frame::Bulk(bytes) = frame else {
        return None;
    };
    std::str::from_utf8(bytes).ok().map(str::to_owned)
}

/// A non-empty UTF-8 bulk string: a node's address.
fn node_id(frame: &Frame) -> Option<NodeId> {
    text(frame)
        .filter(|addr| !addr.is_empty())
        .map(|addr| addr.as_str().into())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(addr: &str, keys: Option<i64>) -> NodeStatus {
        NodeStatus {
            addr: addr.into(),
            keys,
        }
    }

    fn status() -> ClusterStatus {
        ClusterStatus {
            epoch: 3,
            nodes: vec![node("h:1", Some(7)), node("h:2", None)],
            change: None,
            last: None,
        }
    }

    fn change() -> Change {
        Change {
            op: Op::AddNode,
            addr: "h:3".into(),
            phase: Phase::Copying,
            stuck: Some("node h:1 replied ERR x".into()),
            sources: vec!["h:1".into(), "h:2".into()],
            targets: vec!["h:3".into()],
            copied: 37,
            frozen: 41,
            elapsed_ms: 120,
        }
    }

    fn last(outcome: Outcome) -> LastChange {
        LastChange {
            op: Op::RemoveNode,
            addr: "h:2".into(),
            outcome,
            elapsed_ms: 1520,
        }
    }

    fn bulk(text: &'static str) -> Frame {
        Frame::Bulk(Bytes::from_static(text.as_bytes()))
    }

    fn int(n: i64) -> Frame {
        Frame::Integer(n)
    }

    fn array(items: Vec<Frame>) -> Frame {
        Frame::Array(items)
    }

    fn nodes() -> Frame {
        array(vec![
            array(vec![bulk("h:1"), int(7)]),
            array(vec![bulk("h:2"), Frame::NullBulk]),
        ])
    }

    fn change_frame() -> Vec<Frame> {
        vec![
            bulk("add-node"),
            bulk("h:3"),
            bulk("Copying"),
            bulk("node h:1 replied ERR x"),
            array(vec![bulk("h:1"), bulk("h:2")]),
            array(vec![bulk("h:3")]),
            int(37),
            int(41),
            int(120),
        ]
    }

    fn with(change: Frame, last: Frame) -> Frame {
        array(vec![int(3), nodes(), change, last])
    }

    #[test]
    fn wire_form_is_pinned_and_round_trips() {
        let frame = with(Frame::NullBulk, Frame::NullBulk);
        assert_eq!(status().to_frame(), frame);
        assert_eq!(ClusterStatus::from_frame(&frame), Ok(status()));
    }

    #[test]
    fn a_change_in_progress_is_pinned_and_round_trips() {
        let full = ClusterStatus {
            change: Some(change()),
            last: Some(last(Outcome::Finished)),
            ..status()
        };
        let frame = with(
            array(change_frame()),
            array(vec![
                bulk("remove-node"),
                bulk("h:2"),
                bulk("finished"),
                Frame::NullBulk,
                int(1520),
            ]),
        );
        assert_eq!(full.to_frame(), frame);
        assert_eq!(ClusterStatus::from_frame(&frame), Ok(full));
    }

    #[test]
    fn every_phase_and_outcome_round_trips() {
        for phase in Phase::ALL {
            for stuck in [None, Some("why".to_owned())] {
                let status = ClusterStatus {
                    change: Some(Change {
                        phase,
                        stuck: stuck.clone(),
                        sources: vec![],
                        ..change()
                    }),
                    last: Some(last(Outcome::Refused("h:2 is not a member".into()))),
                    ..status()
                };
                assert_eq!(ClusterStatus::from_frame(&status.to_frame()), Ok(status));
            }
        }
    }

    #[test]
    fn anything_else_is_refused() {
        let with_node = |node: Vec<Frame>| {
            array(vec![
                int(1),
                array(vec![array(node)]),
                Frame::NullBulk,
                Frame::NullBulk,
            ])
        };
        let none = || array(vec![]);
        let change_with = |i: usize, value: Frame| {
            let mut items = change_frame();
            items[i] = value;
            with(array(items), Frame::NullBulk)
        };
        let last_with = |result: &'static str, reason: Frame| {
            let last = array(vec![
                bulk("add-node"),
                bulk("h:3"),
                bulk(result),
                reason,
                int(1),
            ]);
            with(Frame::NullBulk, last)
        };
        for frame in [
            Frame::Simple("OK".into()),
            Frame::NullArray,
            array(vec![int(1), none(), Frame::NullBulk]),
            array(vec![int(0), none(), Frame::NullBulk, Frame::NullBulk]),
            array(vec![
                int(1),
                none(),
                Frame::NullBulk,
                Frame::NullBulk,
                int(1),
            ]),
            array(vec![bulk("1"), none(), Frame::NullBulk, Frame::NullBulk]),
            with(bulk("x"), Frame::NullBulk),
            with(Frame::NullBulk, bulk("x")),
            with_node(vec![bulk("h:1")]),
            with_node(vec![bulk("h:1"), int(-1)]),
            with_node(vec![bulk("h:1"), bulk("7")]),
            with_node(vec![bulk(""), int(7)]),
            with_node(vec![Frame::Bulk(Bytes::from_static(b"\xff")), int(7)]),
            with_node(vec![bulk("h:1"), int(7), int(7)]),
            // The change, field by field.
            with(array(change_frame()[..8].to_vec()), Frame::NullBulk),
            change_with(0, bulk("move-node")),
            change_with(0, bulk("ADD-NODE")),
            change_with(1, bulk("")),
            change_with(2, bulk("copying")),
            change_with(2, bulk("Idle")),
            change_with(3, int(1)),
            change_with(4, bulk("h:1")),
            change_with(5, array(vec![int(1)])),
            change_with(6, int(-1)),
            change_with(7, bulk("41")),
            change_with(8, Frame::NullBulk),
            // The last change: a refusal needs a reason, a finish has none.
            last_with("refused", Frame::NullBulk),
            last_with("finished", bulk("why")),
            last_with("failed", Frame::NullBulk),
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
