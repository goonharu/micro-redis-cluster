//! The synchronous `Db` core (Mini 2 D5a): the node's data and every command
//! rule, with no sockets, tasks or clocks. The node's actor is a thin shell
//! around [`Db::execute`].
//!
//! Mini 2's blocking machinery (waiters, key queues, timers) is gone with
//! BLPOP/BRPOP (D1), so a command always finishes in one call and the core
//! simply returns its reply.

use std::collections::{HashMap, VecDeque};

use bytes::Bytes;
use mrc_common::command::{Command, Side};
use mrc_common::resp::Frame;
/// What a key holds (Mini 2 D6b): the same type a key moves as (EXPORT and
/// IMPORT, D10), so a value is copied as it is. Never an empty list: no
/// command leaves one behind (Mini 2 D2b).
pub use mrc_common::transfer::Value;

/// Error text for an operation against the wrong kind of value. Only the node
/// knows a key's type, so this string lives here, not in `mrc-common`.
pub const WRONGTYPE: &str = "WRONGTYPE Operation against a key holding the wrong kind of value";

/// All of the node's data: the one database (DB 0, S1).
///
/// Invariant, checked by the tests: no list is empty (Mini 2 D2b).
#[derive(Debug, Default)]
pub struct Db {
    data: HashMap<Bytes, Value>,
}

impl Db {
    pub fn new() -> Self {
        Self::default()
    }

    /// Run one command and return its reply.
    pub fn execute(&mut self, command: Command) -> Frame {
        match command {
            Command::Get { key } => self.get(&key),
            Command::Set { key, value } => self.set(key, value),
            Command::Exists { keys } => self.exists(&keys),
            Command::Push { key, side, values } => self.push(key, side, values),
            Command::Llen { key } => self.llen(&key),
            Command::Lrange { key, start, stop } => self.lrange(&key, start, stop),
        }
    }

    /// How many keys the node holds.
    pub fn key_count(&self) -> usize {
        self.data.len()
    }

    /// Every key the node holds, in no particular order.
    pub fn keys(&self) -> impl Iterator<Item = &Bytes> {
        self.data.keys()
    }

    /// Store `key` with a whole `value`, replacing whatever it held (IMPORT,
    /// D10 step 3). A list value is never empty (Mini 2 D2b): the wire
    /// formats refuse one.
    pub fn store(&mut self, key: Bytes, value: Value) {
        self.data.insert(key, value);
    }

    /// Delete `key` (a source's drop, D10 step 6). Whether it existed.
    pub fn remove(&mut self, key: &[u8]) -> bool {
        self.data.remove(key).is_some()
    }

    /// The whole value of `key`, if it exists.
    pub fn value(&self, key: &[u8]) -> Option<&Value> {
        self.data.get(key)
    }

    fn get(&self, key: &Bytes) -> Frame {
        match self.data.get(key) {
            Some(Value::String(value)) => Frame::Bulk(value.clone()),
            Some(Value::List(_)) => Frame::Error(WRONGTYPE.into()),
            None => Frame::NullBulk,
        }
    }

    /// SET always succeeds and replaces whatever was there, whatever its type.
    fn set(&mut self, key: Bytes, value: Bytes) -> Frame {
        self.data.insert(key, Value::String(value));
        Frame::Simple("OK".into())
    }

    fn exists(&self, keys: &[Bytes]) -> Frame {
        let found = keys
            .iter()
            .filter(|key| self.data.contains_key(*key))
            .count();
        Frame::Integer(i64::try_from(found).unwrap_or(i64::MAX))
    }

    /// LPUSH / RPUSH: create the list if the key is absent, error if it holds
    /// a string. Values are pushed one at a time, so `LPUSH k a b c` leaves
    /// `[c, b, a]`. The reply is the list length after the push.
    fn push(&mut self, key: Bytes, side: Side, values: Vec<Bytes>) -> Frame {
        // The parser guarantees at least one value; never create an empty
        // list even if that is violated (empty lists must not exist, Mini 2 D2b).
        if values.is_empty() {
            return Frame::Error("ERR internal error: push without values".into());
        }
        let list = match self
            .data
            .entry(key)
            .or_insert_with(|| Value::List(VecDeque::new()))
        {
            Value::List(list) => list,
            Value::String(_) => return Frame::Error(WRONGTYPE.into()),
        };
        for value in values {
            match side {
                Side::Left => list.push_front(value),
                Side::Right => list.push_back(value),
            }
        }
        Frame::Integer(i64::try_from(list.len()).unwrap_or(i64::MAX))
    }

    /// LLEN: a missing key is an empty list (0), a string is WRONGTYPE.
    fn llen(&self, key: &Bytes) -> Frame {
        match self.data.get(key) {
            Some(Value::List(list)) => {
                Frame::Integer(i64::try_from(list.len()).unwrap_or(i64::MAX))
            }
            Some(Value::String(_)) => Frame::Error(WRONGTYPE.into()),
            None => Frame::Integer(0),
        }
    }

    /// LRANGE: a missing key is an empty list, a string is WRONGTYPE.
    fn lrange(&self, key: &Bytes, start: i64, stop: i64) -> Frame {
        match self.data.get(key) {
            Some(Value::List(list)) => {
                let items = range(list.len(), start, stop)
                    .map(|(from, to)| list.range(from..=to).cloned().map(Frame::Bulk).collect())
                    .unwrap_or_default();
                Frame::Array(items)
            }
            Some(Value::String(_)) => Frame::Error(WRONGTYPE.into()),
            None => Frame::Array(Vec::new()),
        }
    }
}

/// Redis's `addListRangeReply` index rules: negative indices count from the
/// end, `start` is clamped to 0 and `stop` to the last element. `None` when
/// the range is empty. Returns valid indices into a list of length `len`.
fn range(len: usize, start: i64, stop: i64) -> Option<(usize, usize)> {
    let len = i64::try_from(len).ok()?;
    // `len + negative` cannot overflow: both are within i64 and of opposite sign.
    let start = (if start < 0 { len + start } else { start }).max(0);
    let stop = if stop < 0 { len + stop } else { stop };
    if start > stop || start >= len {
        return None;
    }
    let stop = stop.min(len - 1);
    Some((usize::try_from(start).ok()?, usize::try_from(stop).ok()?))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn b(s: &str) -> Bytes {
        Bytes::copy_from_slice(s.as_bytes())
    }

    /// Run one command, then check the no-empty-list invariant.
    fn run(db: &mut Db, command: Command) -> Frame {
        let reply = db.execute(command);
        assert!(
            db.data
                .values()
                .all(|value| !matches!(value, Value::List(list) if list.is_empty())),
            "an empty list was left behind"
        );
        reply
    }

    fn get(db: &mut Db, key: &str) -> Frame {
        run(db, Command::Get { key: b(key) })
    }

    fn set(db: &mut Db, key: &str, value: &str) -> Frame {
        run(
            db,
            Command::Set {
                key: b(key),
                value: b(value),
            },
        )
    }

    fn exists(db: &mut Db, keys: &[&str]) -> Frame {
        run(
            db,
            Command::Exists {
                keys: keys.iter().map(|k| b(k)).collect(),
            },
        )
    }

    fn ok() -> Frame {
        Frame::Simple("OK".into())
    }

    #[test]
    fn get_missing_key_is_null() {
        let mut db = Db::new();
        assert_eq!(get(&mut db, "nope"), Frame::NullBulk);
    }

    #[test]
    fn set_then_get() {
        let mut db = Db::new();
        assert_eq!(set(&mut db, "k", "v"), ok());
        assert_eq!(get(&mut db, "k"), Frame::Bulk(b("v")));
    }

    #[test]
    fn set_overwrites() {
        let mut db = Db::new();
        set(&mut db, "k", "one");
        assert_eq!(set(&mut db, "k", "two"), ok());
        assert_eq!(get(&mut db, "k"), Frame::Bulk(b("two")));
    }

    #[test]
    fn empty_value_and_empty_key_are_valid() {
        let mut db = Db::new();
        set(&mut db, "", "");
        assert_eq!(get(&mut db, ""), Frame::Bulk(b("")));
    }

    #[test]
    fn keys_and_values_are_binary_safe() {
        let mut db = Db::new();
        let key = Bytes::from_static(b"\x00\xff\r\n");
        let value = Bytes::from_static(b"\xfe\x00 value");
        run(
            &mut db,
            Command::Set {
                key: key.clone(),
                value: value.clone(),
            },
        );
        assert_eq!(run(&mut db, Command::Get { key }), Frame::Bulk(value));
    }

    #[test]
    fn keys_are_case_sensitive() {
        let mut db = Db::new();
        set(&mut db, "Key", "v");
        assert_eq!(get(&mut db, "key"), Frame::NullBulk);
    }

    #[test]
    fn exists_counts_present_keys() {
        let mut db = Db::new();
        set(&mut db, "a", "1");
        set(&mut db, "b", "2");
        assert_eq!(exists(&mut db, &["a"]), Frame::Integer(1));
        assert_eq!(exists(&mut db, &["zzz"]), Frame::Integer(0));
        assert_eq!(exists(&mut db, &["a", "b", "zzz"]), Frame::Integer(2));
    }

    #[test]
    fn exists_counts_duplicate_keys_each_time() {
        let mut db = Db::new();
        set(&mut db, "a", "1");
        assert_eq!(exists(&mut db, &["a", "a", "a"]), Frame::Integer(3));
    }

    #[test]
    fn exists_sees_empty_string_value() {
        let mut db = Db::new();
        set(&mut db, "k", "");
        assert_eq!(exists(&mut db, &["k"]), Frame::Integer(1));
    }

    #[test]
    fn get_on_a_list_is_wrongtype() {
        let mut db = Db::new();
        db.data
            .insert(b("l"), Value::List(VecDeque::from([b("x")])));
        assert_eq!(get(&mut db, "l"), Frame::Error(WRONGTYPE.into()));
    }

    #[test]
    fn exists_on_a_list_is_fine() {
        let mut db = Db::new();
        db.data
            .insert(b("l"), Value::List(VecDeque::from([b("x")])));
        assert_eq!(exists(&mut db, &["l"]), Frame::Integer(1));
    }

    #[test]
    fn set_replaces_a_list() {
        let mut db = Db::new();
        db.data
            .insert(b("l"), Value::List(VecDeque::from([b("x")])));
        assert_eq!(set(&mut db, "l", "now a string"), ok());
        assert_eq!(get(&mut db, "l"), Frame::Bulk(b("now a string")));
    }

    fn push(db: &mut Db, side: Side, key: &str, values: &[&str]) -> Frame {
        run(
            db,
            Command::Push {
                key: b(key),
                side,
                values: values.iter().map(|v| b(v)).collect(),
            },
        )
    }

    fn list_of(db: &Db, key: &str) -> Vec<Bytes> {
        match db.data.get(&b(key)) {
            Some(Value::List(list)) => list.iter().cloned().collect(),
            other => panic!("expected a list, got {other:?}"),
        }
    }

    fn bs(items: &[&str]) -> Vec<Bytes> {
        items.iter().map(|s| b(s)).collect()
    }

    #[test]
    fn push_creates_a_list_and_returns_its_length() {
        let mut db = Db::new();
        assert_eq!(push(&mut db, Side::Left, "l", &["a"]), Frame::Integer(1));
        assert_eq!(push(&mut db, Side::Right, "l", &["b"]), Frame::Integer(2));
        assert_eq!(list_of(&db, "l"), bs(&["a", "b"]));
    }

    #[test]
    fn rpush_appends_in_argument_order() {
        let mut db = Db::new();
        assert_eq!(
            push(&mut db, Side::Right, "l", &["a", "b", "c"]),
            Frame::Integer(3)
        );
        assert_eq!(list_of(&db, "l"), bs(&["a", "b", "c"]));
    }

    #[test]
    fn lpush_with_several_values_reverses_them() {
        let mut db = Db::new();
        assert_eq!(
            push(&mut db, Side::Left, "l", &["a", "b", "c"]),
            Frame::Integer(3)
        );
        assert_eq!(list_of(&db, "l"), bs(&["c", "b", "a"]));
    }

    #[test]
    fn mixed_pushes_keep_the_ends_straight() {
        let mut db = Db::new();
        push(&mut db, Side::Right, "l", &["m"]);
        push(&mut db, Side::Left, "l", &["l1", "l2"]);
        push(&mut db, Side::Right, "l", &["r1", "r2"]);
        assert_eq!(list_of(&db, "l"), bs(&["l2", "l1", "m", "r1", "r2"]));
    }

    #[test]
    fn push_on_a_string_is_wrongtype_and_changes_nothing() {
        let mut db = Db::new();
        set(&mut db, "s", "v");
        assert_eq!(
            push(&mut db, Side::Left, "s", &["x"]),
            Frame::Error(WRONGTYPE.into())
        );
        assert_eq!(
            push(&mut db, Side::Right, "s", &["x", "y"]),
            Frame::Error(WRONGTYPE.into())
        );
        assert_eq!(get(&mut db, "s"), Frame::Bulk(b("v")));
    }

    #[test]
    fn get_on_a_pushed_list_is_wrongtype() {
        let mut db = Db::new();
        push(&mut db, Side::Right, "l", &["a"]);
        assert_eq!(get(&mut db, "l"), Frame::Error(WRONGTYPE.into()));
    }

    #[test]
    fn exists_sees_a_pushed_list() {
        let mut db = Db::new();
        push(&mut db, Side::Left, "l", &["a"]);
        assert_eq!(exists(&mut db, &["l"]), Frame::Integer(1));
    }

    #[test]
    fn set_over_a_pushed_list_turns_later_pushes_into_wrongtype() {
        let mut db = Db::new();
        push(&mut db, Side::Left, "k", &["a"]);
        set(&mut db, "k", "s");
        assert_eq!(
            push(&mut db, Side::Left, "k", &["a"]),
            Frame::Error(WRONGTYPE.into())
        );
    }

    #[test]
    fn push_keeps_empty_and_binary_elements() {
        let mut db = Db::new();
        let weird = Bytes::from_static(b"\x00\r\n\xff");
        run(
            &mut db,
            Command::Push {
                key: b("l"),
                side: Side::Right,
                values: vec![b(""), weird.clone()],
            },
        );
        assert_eq!(list_of(&db, "l"), vec![b(""), weird]);
    }

    #[test]
    fn push_without_values_never_creates_an_empty_list() {
        let mut db = Db::new();
        assert!(matches!(
            push(&mut db, Side::Left, "l", &[]),
            Frame::Error(_)
        ));
        assert_eq!(exists(&mut db, &["l"]), Frame::Integer(0));
    }

    fn llen(db: &mut Db, key: &str) -> Frame {
        run(db, Command::Llen { key: b(key) })
    }

    #[test]
    fn llen_of_a_missing_key_is_zero() {
        let mut db = Db::new();
        assert_eq!(llen(&mut db, "nope"), Frame::Integer(0));
        assert_eq!(
            exists(&mut db, &["nope"]),
            Frame::Integer(0),
            "LLEN creates nothing"
        );
    }

    #[test]
    fn llen_follows_pushes() {
        let mut db = Db::new();
        push(&mut db, Side::Right, "l", &["a"]);
        assert_eq!(llen(&mut db, "l"), Frame::Integer(1));
        push(&mut db, Side::Left, "l", &["b", "c"]);
        assert_eq!(llen(&mut db, "l"), Frame::Integer(3));
    }

    #[test]
    fn llen_on_a_string_is_wrongtype() {
        let mut db = Db::new();
        set(&mut db, "s", "v");
        assert_eq!(llen(&mut db, "s"), Frame::Error(WRONGTYPE.into()));
    }

    #[test]
    fn llen_after_set_replaces_a_list_is_wrongtype() {
        let mut db = Db::new();
        push(&mut db, Side::Right, "k", &["a"]);
        set(&mut db, "k", "s");
        assert_eq!(llen(&mut db, "k"), Frame::Error(WRONGTYPE.into()));
    }

    fn lrange(db: &mut Db, key: &str, start: i64, stop: i64) -> Frame {
        run(
            db,
            Command::Lrange {
                key: b(key),
                start,
                stop,
            },
        )
    }

    fn array(items: &[&str]) -> Frame {
        Frame::Array(items.iter().map(|s| Frame::Bulk(b(s))).collect())
    }

    /// The list from the Redis LRANGE reference: `[one, two, three]`.
    fn one_two_three() -> Db {
        let mut db = Db::new();
        push(&mut db, Side::Right, "l", &["one", "two", "three"]);
        db
    }

    #[test]
    fn lrange_matches_the_redis_reference_examples() {
        let mut db = one_two_three();
        assert_eq!(lrange(&mut db, "l", 0, 0), array(&["one"]));
        assert_eq!(lrange(&mut db, "l", -3, 2), array(&["one", "two", "three"]));
        assert_eq!(
            lrange(&mut db, "l", -100, 100),
            array(&["one", "two", "three"])
        );
        assert_eq!(lrange(&mut db, "l", 5, 10), array(&[]));
    }

    #[test]
    fn lrange_whole_list_and_slices() {
        let mut db = one_two_three();
        assert_eq!(lrange(&mut db, "l", 0, -1), array(&["one", "two", "three"]));
        assert_eq!(lrange(&mut db, "l", 1, 1), array(&["two"]));
        assert_eq!(lrange(&mut db, "l", 1, -1), array(&["two", "three"]));
        assert_eq!(lrange(&mut db, "l", -2, -1), array(&["two", "three"]));
        assert_eq!(lrange(&mut db, "l", 0, -3), array(&["one"]));
    }

    #[test]
    fn lrange_empty_ranges() {
        let mut db = one_two_three();
        assert_eq!(lrange(&mut db, "l", 2, 1), array(&[]), "start after stop");
        assert_eq!(lrange(&mut db, "l", 3, 3), array(&[]), "start == len");
        assert_eq!(
            lrange(&mut db, "l", 0, -4),
            array(&[]),
            "stop before the head"
        );
        assert_eq!(
            lrange(&mut db, "l", -100, -50),
            array(&[]),
            "both before the head"
        );
        assert_eq!(lrange(&mut db, "l", -1, -2), array(&[]));
    }

    #[test]
    fn lrange_extreme_indices_never_panic() {
        let mut db = one_two_three();
        let all = array(&["one", "two", "three"]);
        assert_eq!(lrange(&mut db, "l", i64::MIN, i64::MAX), all);
        assert_eq!(lrange(&mut db, "l", i64::MIN, i64::MIN), array(&[]));
        assert_eq!(lrange(&mut db, "l", i64::MAX, i64::MAX), array(&[]));
        assert_eq!(lrange(&mut db, "l", i64::MAX, i64::MIN), array(&[]));
        assert_eq!(lrange(&mut db, "l", 0, i64::MAX), all);
    }

    #[test]
    fn lrange_of_a_missing_key_is_an_empty_array() {
        let mut db = Db::new();
        assert_eq!(lrange(&mut db, "nope", 0, -1), array(&[]));
        assert_eq!(
            exists(&mut db, &["nope"]),
            Frame::Integer(0),
            "LRANGE creates nothing"
        );
    }

    #[test]
    fn lrange_on_a_string_is_wrongtype() {
        let mut db = Db::new();
        set(&mut db, "s", "v");
        assert_eq!(lrange(&mut db, "s", 0, -1), Frame::Error(WRONGTYPE.into()));
    }

    #[test]
    fn lrange_does_not_change_the_list() {
        let mut db = one_two_three();
        lrange(&mut db, "l", 0, 0);
        assert_eq!(list_of(&db, "l"), bs(&["one", "two", "three"]));
    }

    #[test]
    fn lrange_shows_lpush_order() {
        let mut db = Db::new();
        push(&mut db, Side::Left, "l", &["a", "b", "c"]);
        assert_eq!(lrange(&mut db, "l", 0, -1), array(&["c", "b", "a"]));
    }

    #[test]
    fn range_follows_redis_rules() {
        assert_eq!(range(0, 0, -1), None, "empty list");
        assert_eq!(range(5, 0, -1), Some((0, 4)));
        assert_eq!(range(5, -2, 100), Some((3, 4)));
        assert_eq!(range(5, -100, 1), Some((0, 1)));
        assert_eq!(range(5, 4, 4), Some((4, 4)));
        assert_eq!(range(5, 5, 9), None);
    }

    #[test]
    fn lists_in_different_keys_are_independent() {
        let mut db = Db::new();
        push(&mut db, Side::Left, "a", &["1"]);
        push(&mut db, Side::Left, "b", &["2"]);
        assert_eq!(list_of(&db, "a"), bs(&["1"]));
        assert_eq!(list_of(&db, "b"), bs(&["2"]));
    }
}
