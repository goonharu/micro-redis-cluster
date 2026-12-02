//! The consistent-hash ring (D4). Every process builds its ring here and
//! nowhere else, so the same members and vnodes always give the same owners.

use std::collections::BTreeSet;
use std::sync::Arc;

use xxhash_rust::xxh3::xxh3_64;

/// A node's identity: its address exactly as given to `cluster-ctl add-node`,
/// never normalized (D4).
pub type NodeId = Arc<str>;

/// Where `key` sits on the ring: xxh3 64-bit, seed 0, of its raw bytes (S5).
pub fn key_position(key: &[u8]) -> u64 {
    xxh3_64(key)
}

/// The token of virtual node `index` of node `id` (D4).
fn token(id: &str, index: u32) -> u64 {
    xxh3_64(format!("{id}#{index}").as_bytes())
}

/// The ring: every node's tokens, sorted by `(token, id)`. Each token owns
/// the positions from the previous token (exclusive) up to itself (inclusive).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Ring {
    tokens: Vec<(u64, NodeId)>,
}

impl Ring {
    /// Build the ring from the member set, with `vnodes` tokens per member.
    /// Order and repetition of `members` make no difference.
    pub fn new<I, S>(members: I, vnodes: u32) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<NodeId>,
    {
        let members: BTreeSet<NodeId> = members.into_iter().map(Into::into).collect();
        let mut tokens = Vec::new();
        for id in &members {
            for index in 0..vnodes {
                tokens.push((token(id, index), Arc::clone(id)));
            }
        }
        Self::from_tokens(tokens)
    }

    /// Equal tokens sort by node id (byte order), so the smaller id comes
    /// first and owns the position (D4).
    fn from_tokens(mut tokens: Vec<(u64, NodeId)>) -> Self {
        tokens.sort_unstable();
        Self { tokens }
    }

    /// The node that owns `key`; `None` only if the ring is empty.
    pub fn owner(&self, key: &[u8]) -> Option<&NodeId> {
        self.owner_at(key_position(key))
    }

    /// The node that owns `position`: the first token at or after it, wrapping
    /// to the first token of all when there is none.
    pub fn owner_at(&self, position: u64) -> Option<&NodeId> {
        let index = self.tokens.partition_point(|(token, _)| *token < position);
        self.tokens
            .get(index)
            .or_else(|| self.tokens.first())
            .map(|(_, id)| id)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    const A: &str = "127.0.0.1:7001";
    const B: &str = "127.0.0.1:7002";
    const C: &str = "127.0.0.1:7003";
    const D: &str = "127.0.0.1:7004";

    fn keys() -> impl Iterator<Item = String> {
        (0..10_000).map(|i| format!("k{i}"))
    }

    fn owner(ring: &Ring, key: &str) -> String {
        ring.owner(key.as_bytes()).expect("no owner").to_string()
    }

    fn explicit(tokens: &[(u64, &str)]) -> Ring {
        Ring::from_tokens(tokens.iter().map(|(t, id)| (*t, (*id).into())).collect())
    }

    #[test]
    fn key_position_is_xxh3_64_seed_0() {
        // Reference values of XXH3_64bits.
        assert_eq!(key_position(b""), 0x2d06_8005_38d3_94c2);
        assert_eq!(key_position(b"a"), 0xe6c6_32b6_1e96_4e1f);
        assert_eq!(key_position(b"abc"), 0x78af_5f94_892f_3950);
        // Raw bytes: not only UTF-8.
        assert_ne!(key_position(b"\xff\x00"), key_position(b"\xff"));
    }

    #[test]
    fn golden_tokens() {
        // Pins the token format `{id}#{i}` and the hash.
        assert_eq!(token(A, 0), xxh3_64(b"127.0.0.1:7001#0"));
        assert_eq!(token(A, 99), xxh3_64(b"127.0.0.1:7001#99"));
        assert_eq!(token(A, 0), 17_407_572_680_385_803_398);
    }

    #[test]
    fn golden_owners() {
        // Changing any of these means old and new builds disagree about who
        // owns what.
        let ring = Ring::new([A, B, C], 100);
        for (key, expected) in [
            ("k0", B),
            ("k1", B),
            ("k2", C),
            ("k3", B),
            ("k4", C),
            ("k5", A),
            ("k6", B),
            ("k7", B),
        ] {
            assert_eq!(owner(&ring, key), expected, "{key}");
        }
    }

    #[test]
    fn a_token_owns_up_to_and_including_itself_and_the_top_wraps() {
        let ring = explicit(&[(10, "a"), (20, "b"), (30, "c")]);
        for (position, expected) in [
            (0, "a"),
            (10, "a"),
            (11, "b"),
            (20, "b"),
            (21, "c"),
            (30, "c"),
            (31, "a"),
            (u64::MAX, "a"),
        ] {
            let owner = ring.owner_at(position).expect("no owner");
            assert_eq!(&**owner, expected, "{position}");
        }
    }

    #[test]
    fn tokens_at_the_ends_of_the_ring() {
        let ring = explicit(&[(0, "a"), (u64::MAX, "b")]);
        for (position, expected) in [(0, "a"), (1, "b"), (u64::MAX, "b")] {
            let owner = ring.owner_at(position).expect("no owner");
            assert_eq!(&**owner, expected, "{position}");
        }
    }

    #[test]
    fn owner_matches_a_plain_scan_of_the_definition() {
        let ring = Ring::new([A, B, C], 100);
        for key in keys() {
            let position = key_position(key.as_bytes());
            // The smallest (token, id) at or after the position; failing
            // that, the smallest of all.
            let expected = ring
                .tokens
                .iter()
                .filter(|(token, _)| *token >= position)
                .min()
                .or_else(|| ring.tokens.iter().min())
                .map(|(_, id)| id);
            assert_eq!(ring.owner_at(position), expected, "{key}");
        }
    }

    #[test]
    fn equal_tokens_belong_to_the_smaller_id() {
        // Byte order, not numeric: ":10" sorts before ":9".
        for tokens in [[(5, "h:9"), (5, "h:10")], [(5, "h:10"), (5, "h:9")]] {
            let ring = explicit(&tokens);
            for position in [0, 5, 6] {
                assert_eq!(ring.owner_at(position).map(|id| &**id), Some("h:10"));
            }
        }
        let ring = explicit(&[(5, "b"), (5, "a"), (9, "c")]);
        assert_eq!(ring.owner_at(6).map(|id| &**id), Some("c"));
    }

    #[test]
    fn member_order_and_repetition_do_not_matter() {
        let ring = Ring::new([A, B, C], 100);
        assert_eq!(ring.tokens.len(), 300);
        assert_eq!(Ring::new([C, A, B], 100), ring);
        assert_eq!(Ring::new([B, C, A, B], 100), ring);
    }

    #[test]
    fn an_empty_ring_has_no_owner() {
        let ring = Ring::new(Vec::<NodeId>::new(), 100);
        assert_eq!(ring.owner(b"k"), None);
        assert_eq!(ring.owner_at(0), None);
        assert_eq!(ring.owner_at(u64::MAX), None);
    }

    #[test]
    fn a_single_member_owns_everything() {
        for vnodes in [1, 100] {
            let ring = Ring::new([A], vnodes);
            for key in keys() {
                assert_eq!(owner(&ring, &key), A);
            }
        }
    }

    #[test]
    fn every_member_owns_some_keys() {
        let ring = Ring::new([A, B, C], 100);
        let mut counts = HashMap::new();
        for key in keys() {
            *counts.entry(owner(&ring, &key)).or_insert(0) += 1;
        }
        assert_eq!(counts.len(), 3, "{counts:?}");
    }

    #[test]
    fn adding_a_node_only_moves_keys_to_it() {
        for vnodes in [1, 10, 100] {
            let before = Ring::new([A, B, C], vnodes);
            let after = Ring::new([A, B, C, D], vnodes);
            let mut moved = 0;
            for key in keys() {
                let (old, new) = (owner(&before, &key), owner(&after, &key));
                if old != new {
                    assert_eq!(new, D, "{key} moved from {old}");
                    moved += 1;
                }
            }
            assert!(moved > 0, "vnodes {vnodes}");
        }
    }

    #[test]
    fn removing_a_node_only_moves_keys_that_were_on_it() {
        for vnodes in [1, 10, 100] {
            let before = Ring::new([A, B, C, D], vnodes);
            let after = Ring::new([A, C, D], vnodes);
            let mut moved = 0;
            for key in keys() {
                let (old, new) = (owner(&before, &key), owner(&after, &key));
                assert_eq!(old != new, old == B, "{key}: {old} -> {new}");
                moved += usize::from(old != new);
            }
            assert!(moved > 0, "vnodes {vnodes}");
        }
    }
}
