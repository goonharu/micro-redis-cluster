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

/// A stretch of the ring (G3). One owner having the whole ring is its own
/// variant, so a span is never ambiguous between "everything" and "nothing".
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Range {
    /// Every position.
    Full,
    /// Part of the ring.
    Span(Span),
}

impl Range {
    pub fn contains(&self, position: u64) -> bool {
        match self {
            Self::Full => true,
            Self::Span(span) => span.contains(position),
        }
    }
}

/// `(lo, hi]`, with `lo != hi` guaranteed by [`Span::new`]. When `lo > hi` it
/// wraps past the top of the ring.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Span {
    lo: u64,
    hi: u64,
}

impl Span {
    /// `None` when `lo == hi`: that would be zero-width.
    pub fn new(lo: u64, hi: u64) -> Option<Self> {
        (lo != hi).then_some(Self { lo, hi })
    }

    /// The exclusive lower end.
    pub fn lo(&self) -> u64 {
        self.lo
    }

    /// The inclusive upper end.
    pub fn hi(&self) -> u64 {
        self.hi
    }

    pub fn contains(&self, position: u64) -> bool {
        if self.lo < self.hi {
            self.lo < position && position <= self.hi
        } else {
            position > self.lo || position <= self.hi
        }
    }
}

/// A range whose owner differs between two rings. `None` is the owner in an
/// empty ring. `from` and `to` are never equal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RangeChange {
    pub range: Range,
    pub from: Option<NodeId>,
    pub to: Option<NodeId>,
}

/// Join neighboring stretches that have the same label. `points` are the
/// stretches' upper ends with their labels, sorted and distinct by position;
/// each stretch starts where the previous one ends, the first at the last.
/// The results are as long as possible and sorted by upper end.
fn join<L: PartialEq + Copy>(points: &[(u64, L)]) -> Vec<(Range, L)> {
    let Some(&(_, first)) = points.first() else {
        return Vec::new();
    };
    // A stretch ends for good only where the next one (cyclically) differs.
    let next_labels = points.iter().skip(1).map(|&(_, label)| label);
    let ends: Vec<(u64, L)> = points
        .iter()
        .zip(next_labels.chain([first]))
        .filter(|((_, label), next)| label != next)
        .map(|(&point, _)| point)
        .collect();
    let Some(&(last, _)) = ends.last() else {
        return vec![(Range::Full, first)];
    };
    let mut lo = last;
    let mut joined = Vec::with_capacity(ends.len());
    for (hi, label) in ends {
        // Never `None`: the ends are distinct, and there are at least two.
        if let Some(span) = Span::new(lo, hi) {
            joined.push((Range::Span(span), label));
        }
        lo = hi;
    }
    joined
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

    /// The ranges `id` owns, each as long as possible; none if it is not a
    /// member.
    pub fn ranges_of(&self, id: &str) -> Vec<Range> {
        // Of tied tokens only the first owns anything; the others' ranges
        // would be zero-width (G3).
        let mut points: Vec<(u64, &NodeId)> = self.tokens.iter().map(|(t, id)| (*t, id)).collect();
        points.dedup_by_key(|(token, _)| *token);
        join(&points)
            .into_iter()
            .filter(|(_, owner)| ***owner == *id)
            .map(|(range, _)| range)
            .collect()
    }

    /// Every range whose owner differs between `self` (before) and `after`.
    pub fn diff(&self, after: &Ring) -> Vec<RangeChange> {
        // Between neighboring tokens of either ring, neither owner changes.
        let positions: BTreeSet<u64> = self
            .tokens
            .iter()
            .chain(&after.tokens)
            .map(|(token, _)| *token)
            .collect();
        let points: Vec<_> = positions
            .into_iter()
            .map(|position| {
                (
                    position,
                    (self.owner_at(position), after.owner_at(position)),
                )
            })
            .collect();
        join(&points)
            .into_iter()
            .filter(|(_, (from, to))| from != to)
            .map(|(range, (from, to))| RangeChange {
                range,
                from: from.cloned(),
                to: to.cloned(),
            })
            .collect()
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

    fn span(lo: u64, hi: u64) -> Range {
        Range::Span(Span::new(lo, hi).expect("zero-width span"))
    }

    fn change(range: Range, from: Option<&str>, to: Option<&str>) -> RangeChange {
        RangeChange {
            range,
            from: from.map(Into::into),
            to: to.map(Into::into),
        }
    }

    /// Positions worth checking: every token and its neighbors, the ends of
    /// the ring, and the key set.
    fn positions(rings: &[&Ring]) -> Vec<u64> {
        let mut positions = vec![0, u64::MAX];
        for (token, _) in rings.iter().flat_map(|ring| &ring.tokens) {
            positions.extend([token.wrapping_sub(1), *token, token.wrapping_add(1)]);
        }
        positions.extend(keys().map(|key| key_position(key.as_bytes())));
        positions
    }

    /// Check a diff against the two rings' owners, position by position.
    fn check_diff(before: &Ring, after: &Ring) -> Vec<RangeChange> {
        let changes = before.diff(after);
        for position in positions(&[before, after]) {
            let covering: Vec<_> = changes
                .iter()
                .filter(|change| change.range.contains(position))
                .collect();
            let (from, to) = (before.owner_at(position), after.owner_at(position));
            if from == to {
                assert!(covering.is_empty(), "{position} did not move: {covering:?}");
            } else {
                assert_eq!(covering.len(), 1, "{position}: {covering:?}");
                assert_eq!(covering[0].from.as_ref(), from, "{position}");
                assert_eq!(covering[0].to.as_ref(), to, "{position}");
            }
        }
        changes
    }

    #[test]
    fn ranges_exclude_lo_include_hi_and_wrap() {
        for (range, inside, outside) in [
            (span(10, 20), vec![11, 20], vec![0, 10, 21, u64::MAX]),
            (span(20, 10), vec![21, u64::MAX, 0, 10], vec![11, 20]),
            (span(u64::MAX, 0), vec![0], vec![1, u64::MAX]),
            (span(0, u64::MAX), vec![1, u64::MAX], vec![0]),
            (Range::Full, vec![0, 10, u64::MAX], vec![]),
        ] {
            assert!(inside.iter().all(|p| range.contains(*p)), "{range:?}");
            assert!(!outside.iter().any(|p| range.contains(*p)), "{range:?}");
        }
    }

    #[test]
    fn a_span_is_never_zero_width_g3() {
        for x in [0, 10, u64::MAX] {
            assert_eq!(Span::new(x, x), None);
        }
        let span = Span::new(20, 10).expect("a valid span");
        assert_eq!((span.lo(), span.hi()), (20, 10));
    }

    #[test]
    fn ranges_of_small_rings() {
        let ring = explicit(&[(10, "a"), (20, "b"), (30, "c")]);
        assert_eq!(ring.ranges_of("a"), [span(30, 10)]);
        assert_eq!(ring.ranges_of("b"), [span(10, 20)]);
        assert_eq!(ring.ranges_of("c"), [span(20, 30)]);
        assert_eq!(ring.ranges_of("nobody"), []);
        // Neighbors with the same owner are one range, also across the top.
        let ring = explicit(&[(10, "a"), (20, "b"), (30, "b"), (40, "a")]);
        assert_eq!(ring.ranges_of("a"), [span(30, 10)]);
        assert_eq!(ring.ranges_of("b"), [span(10, 30)]);
    }

    #[test]
    fn a_single_owner_has_the_full_ring_g3() {
        assert_eq!(explicit(&[(10, "a")]).ranges_of("a"), [Range::Full]);
        for vnodes in [1, 100] {
            assert_eq!(Ring::new([A], vnodes).ranges_of(A), [Range::Full]);
        }
    }

    #[test]
    fn tied_tokens_leave_no_zero_width_range_g3() {
        let ring = explicit(&[(5, "b"), (5, "a"), (9, "c")]);
        assert_eq!(ring.ranges_of("a"), [span(9, 5)]);
        assert_eq!(ring.ranges_of("b"), []);
        assert_eq!(ring.ranges_of("c"), [span(5, 9)]);
        // Two nodes on one shared token: one owns all, the other nothing.
        let ring = explicit(&[(5, "b"), (5, "a")]);
        assert_eq!(ring.ranges_of("a"), [Range::Full]);
        assert_eq!(ring.ranges_of("b"), []);
    }

    #[test]
    fn an_empty_ring_has_no_ranges() {
        assert_eq!(Ring::new(Vec::<NodeId>::new(), 100).ranges_of(A), []);
    }

    #[test]
    fn exactly_the_owners_ranges_contain_a_position() {
        for vnodes in [1, 10, 100] {
            let ring = Ring::new([A, B, C], vnodes);
            let ranges = [A, B, C].map(|id| (id, ring.ranges_of(id)));
            for position in positions(&[&ring]) {
                let holders: Vec<&str> = ranges
                    .iter()
                    .flat_map(|(id, ranges)| ranges.iter().map(move |range| (*id, range)))
                    .filter(|(_, range)| range.contains(position))
                    .map(|(id, _)| id)
                    .collect();
                let owner = ring.owner_at(position).expect("no owner");
                assert_eq!(holders, [&**owner], "{position}");
            }
        }
    }

    #[test]
    fn diff_of_small_rings() {
        let before = explicit(&[(10, "a"), (30, "b")]);
        let after = explicit(&[(10, "a"), (20, "c"), (30, "b")]);
        let added = [change(span(10, 20), Some("b"), Some("c"))];
        let removed = [change(span(10, 20), Some("c"), Some("b"))];
        assert_eq!(before.diff(&after), added);
        assert_eq!(after.diff(&before), removed);
        // A moved range that wraps past the top.
        let after = explicit(&[(5, "c"), (10, "a"), (30, "b")]);
        assert_eq!(
            before.diff(&after),
            [change(span(30, 5), Some("a"), Some("c"))]
        );
    }

    #[test]
    fn diff_of_equal_rings_is_empty() {
        let ring = Ring::new([A, B, C], 100);
        assert_eq!(ring.diff(&Ring::new([C, B, A], 100)), []);
        let empty = Ring::new(Vec::<NodeId>::new(), 100);
        assert_eq!(empty.diff(&empty), []);
        // Different tokens, same single owner: nothing changes hands.
        assert_eq!(Ring::new([A], 1).diff(&Ring::new([A], 100)), []);
    }

    #[test]
    fn diff_with_an_empty_ring_has_no_owner_on_one_side_g3() {
        let empty = Ring::new(Vec::<NodeId>::new(), 100);
        let one = Ring::new([A], 100);
        let first = [change(Range::Full, None, Some(A))];
        let last = [change(Range::Full, Some(A), None)];
        assert_eq!(empty.diff(&one), first);
        assert_eq!(one.diff(&empty), last);
        check_diff(&empty, &Ring::new([A, B, C], 100));
    }

    #[test]
    fn diff_between_two_single_owners_is_the_full_ring() {
        assert_eq!(
            Ring::new([A], 100).diff(&Ring::new([B], 100)),
            [change(Range::Full, Some(A), Some(B))]
        );
    }

    #[test]
    fn diff_matches_the_owners_when_adding_and_removing() {
        for vnodes in [1, 10, 100] {
            let three = Ring::new([A, B, C], vnodes);
            let four = Ring::new([A, B, C, D], vnodes);
            let added = check_diff(&three, &four);
            assert!(!added.is_empty());
            assert!(added.iter().all(|c| c.to.as_deref() == Some(D)));
            let removed = check_diff(&four, &three);
            assert!(removed.iter().all(|c| c.from.as_deref() == Some(D)));
            assert_eq!(added.len(), removed.len());
            // Down to one node and back, where Full ranges appear.
            check_diff(&Ring::new([A, B], vnodes), &Ring::new([A], vnodes));
            check_diff(&Ring::new([A], vnodes), &Ring::new([A, B], vnodes));
        }
    }

    #[test]
    fn diff_handles_tied_tokens() {
        let alone = explicit(&[(5, "b"), (9, "c")]);
        let tied = explicit(&[(5, "b"), (5, "a"), (9, "c")]);
        assert_eq!(
            check_diff(&alone, &tied),
            [change(span(9, 5), Some("b"), Some("a"))]
        );
        // A tie the newcomer loses moves nothing.
        let lost = explicit(&[(5, "b"), (5, "z"), (9, "c")]);
        assert_eq!(check_diff(&alone, &lost), []);
    }
}
