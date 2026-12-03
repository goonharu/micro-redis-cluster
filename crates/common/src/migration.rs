//! Who owns what during one membership change (MIGRATION.md sections 2 and 4):
//! the ownership test every node applies to every data command (D9a), the
//! freeze test of a source (R1), and which nodes are sources, targets or
//! unaffected in a change (D10). Pure functions over rings, so they are
//! unit-tested over fixed key sets (D7a).

use std::collections::BTreeSet;

use crate::ring::{NodeId, Ring, key_position};
use crate::ring_info::RingInfo;

/// Whether `id` owns `key` under `ring` (D9a). A node that is not a member,
/// or an empty ring, owns nothing.
pub fn owns(ring: &Ring, id: &str, key: &[u8]) -> bool {
    owns_at(ring, id, key_position(key))
}

/// Whether `key` is frozen on node `id` while it changes from ring `old` to
/// ring `new` (R1): `id` owns it under `old` and not under `new`. A test on the
/// key's position, so a key that does not exist yet is frozen too if it would
/// be moving.
pub fn is_frozen(old: &Ring, new: &Ring, id: &str, key: &[u8]) -> bool {
    let position = key_position(key);
    owns_at(old, id, position) && !owns_at(new, id, position)
}

fn owns_at(ring: &Ring, id: &str, position: u64) -> bool {
    ring.owner_at(position).is_some_and(|owner| **owner == *id)
}

/// Why a change cannot be run.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SplitError {
    /// Consistent hashing rules this out for one add-node or one remove-node
    /// (MIGRATION.md section 2), and the protocol relies on it.
    #[error("node {0} would both give and receive keys")]
    SourceAndTarget(NodeId),
}

/// The part each node plays in the change from one ring to the next
/// (MIGRATION.md section 2). Every node of either ring is in exactly one set.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Split {
    sources: BTreeSet<NodeId>,
    targets: BTreeSet<NodeId>,
    unaffected: BTreeSet<NodeId>,
}

impl Split {
    /// Compare ring `old` with ring `new`. Refused if a node would be both a
    /// source and a target.
    pub fn between(old: &RingInfo, new: &RingInfo) -> Result<Self, SplitError> {
        let mut sources = BTreeSet::new();
        let mut targets = BTreeSet::new();
        for change in old.ring().diff(&new.ring()) {
            // `None` is the owner in an empty ring: nobody to freeze or fill.
            sources.extend(change.from);
            targets.extend(change.to);
        }
        if let Some(both) = sources.intersection(&targets).next() {
            return Err(SplitError::SourceAndTarget(both.clone()));
        }
        let unaffected = old
            .members()
            .iter()
            .chain(new.members())
            .filter(|id| !sources.contains(*id) && !targets.contains(*id))
            .cloned()
            .collect();
        Ok(Self {
            sources,
            targets,
            unaffected,
        })
    }

    /// Nodes that own, under the old ring, keys they will not own under the
    /// new one. Frozen at step 1, released at step 6.
    pub fn sources(&self) -> &BTreeSet<NodeId> {
        &self.sources
    }

    /// Nodes that will own, under the new ring, keys they did not own under
    /// the old one. Filled at steps 2-3, installed at step 4.
    pub fn targets(&self) -> &BTreeSet<NodeId> {
        &self.targets
    }

    /// Every other node of either ring: it owns the same keys under both.
    /// Installed at step 7.
    pub fn unaffected(&self) -> &BTreeSet<NodeId> {
        &self.unaffected
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const A: &str = "127.0.0.1:7001";
    const B: &str = "127.0.0.1:7002";
    const C: &str = "127.0.0.1:7003";
    const D: &str = "127.0.0.1:7004";

    fn keys() -> impl Iterator<Item = String> {
        (0..10_000).map(|i| format!("k{i}"))
    }

    fn info(epoch: i64, vnodes: u32, members: &[&str]) -> RingInfo {
        let members = members.iter().map(|id| (*id).into()).collect();
        RingInfo::new(epoch, vnodes, members).unwrap()
    }

    fn set(ids: &[&str]) -> BTreeSet<NodeId> {
        ids.iter().map(|id| (*id).into()).collect()
    }

    fn owner(ring: &Ring, key: &str) -> String {
        ring.owner(key.as_bytes()).expect("no owner").to_string()
    }

    #[test]
    fn exactly_the_owner_owns_a_key() {
        let ring = Ring::new([A, B, C], 100);
        for key in keys() {
            let owner = owner(&ring, &key);
            for id in [A, B, C, D] {
                assert_eq!(owns(&ring, id, key.as_bytes()), id == owner, "{key} {id}");
            }
        }
    }

    #[test]
    fn nobody_owns_anything_in_an_empty_ring() {
        let empty = Ring::new(Vec::<NodeId>::new(), 100);
        assert!(!owns(&empty, A, b"k"));
        assert!(!owns(&empty, "", b""));
    }

    #[test]
    fn a_key_is_frozen_on_its_old_owner_iff_it_moves_r1() {
        for vnodes in [1, 10, 100] {
            let three = Ring::new([A, B, C], vnodes);
            let four = Ring::new([A, B, C, D], vnodes);
            let without_b = Ring::new([A, C, D], vnodes);
            for (old, new) in [(&three, &four), (&four, &without_b)] {
                for key in keys() {
                    let (from, to) = (owner(old, &key), owner(new, &key));
                    for id in [A, B, C, D] {
                        let expected = id == from && from != to;
                        let frozen = is_frozen(old, new, id, key.as_bytes());
                        assert_eq!(frozen, expected, "{key} {id}: {from} -> {to}");
                    }
                }
            }
        }
    }

    #[test]
    fn nothing_is_frozen_between_equal_rings() {
        let ring = Ring::new([A, B, C], 100);
        for key in keys() {
            for id in [A, B, C] {
                assert!(!is_frozen(&ring, &ring, id, key.as_bytes()), "{key} {id}");
            }
        }
    }

    #[test]
    fn add_node_has_one_target_and_its_neighbors_as_sources() {
        for vnodes in [1, 10, 100] {
            let old = info(1, vnodes, &[A, B, C]);
            let new = info(2, vnodes, &[A, B, C, D]);
            let split = Split::between(&old, &new).unwrap();
            assert_eq!(split.targets(), &set(&[D]), "vnodes {vnodes}");
            assert!(!split.sources().is_empty(), "vnodes {vnodes}");
            check_split(&old, &new, &split);
        }
    }

    #[test]
    fn remove_node_has_one_source_and_its_neighbors_as_targets() {
        for vnodes in [1, 10, 100] {
            let old = info(1, vnodes, &[A, B, C, D]);
            let new = info(2, vnodes, &[A, C, D]);
            let split = Split::between(&old, &new).unwrap();
            assert_eq!(split.sources(), &set(&[B]), "vnodes {vnodes}");
            assert!(!split.targets().is_empty(), "vnodes {vnodes}");
            check_split(&old, &new, &split);
        }
    }

    /// Check a split key by key: every moving key leaves a source for a
    /// target, every node is in exactly one set, and an unaffected node owns
    /// the same keys under both rings (I4).
    fn check_split(old: &RingInfo, new: &RingInfo, split: &Split) {
        let (before, after) = (old.ring(), new.ring());
        let mut seen_sources = BTreeSet::new();
        let mut seen_targets = BTreeSet::new();
        for key in keys() {
            let (from, to) = (owner(&before, &key), owner(&after, &key));
            if from != to {
                assert!(split.sources().contains(from.as_str()), "{key}: {from}");
                assert!(split.targets().contains(to.as_str()), "{key}: {to}");
                seen_sources.insert(from);
                seen_targets.insert(to);
            }
            for id in split.unaffected() {
                let bytes = key.as_bytes();
                assert_eq!(
                    owns(&before, id, bytes),
                    owns(&after, id, bytes),
                    "{key} {id}"
                );
            }
        }
        // With 10,000 keys, every source and target shows up.
        assert_eq!(seen_sources.len(), split.sources().len());
        assert_eq!(seen_targets.len(), split.targets().len());
        let everyone: BTreeSet<NodeId> =
            old.members().iter().chain(new.members()).cloned().collect();
        let mut counted = 0;
        for id in &everyone {
            let roles = [split.sources(), split.targets(), split.unaffected()];
            let count = roles.iter().filter(|role| role.contains(id)).count();
            assert_eq!(count, 1, "{id}");
            counted += 1;
        }
        let total = split.sources().len() + split.targets().len() + split.unaffected().len();
        assert_eq!(total, counted);
    }

    #[test]
    fn equal_rings_move_nothing_and_leave_everyone_unaffected() {
        let old = info(1, 100, &[A, B, C]);
        let new = info(2, 100, &[C, B, A]);
        let split = Split::between(&old, &new).unwrap();
        assert!(split.sources().is_empty());
        assert!(split.targets().is_empty());
        assert_eq!(split.unaffected(), &set(&[A, B, C]));
    }

    #[test]
    fn a_node_both_giving_and_receiving_is_refused() {
        // Replacing B with D in one step: A takes some of B's keys and gives
        // some of its own to D. That is not one add-node or one remove-node.
        let old = info(1, 100, &[A, B]);
        let new = info(2, 100, &[A, D]);
        assert_eq!(
            Split::between(&old, &new),
            Err(SplitError::SourceAndTarget(A.into()))
        );
    }
}
