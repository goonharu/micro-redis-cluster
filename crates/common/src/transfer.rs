//! Moving keys between nodes (D10 steps 2-3, M3 wire formats): `MRC.EXPORT`
//! and its reply, `MRC.IMPORT`, and the limits every chunk keeps to.
//!
//! - `MRC.EXPORT <epoch> <cursor> <count>` -> `[next, [entry...]]`, an entry
//!   being `[key, "string", value]` or `[key, "list", [item...]]`. `next` is 0
//!   when the snapshot is done.
//! - `MRC.IMPORT <epoch> <entry>...`, flat: `<key> string <value>` or
//!   `<key> list <m> <item>...` -> `:<keys stored>`.

use std::collections::{HashSet, VecDeque};

use bytes::Bytes;

use crate::command::wrong_arity;
use crate::resp::{Frame, MAX_ARRAY_LEN, parse_integer};

/// `MRC.EXPORT`: the next chunk of a source's snapshot.
pub const EXPORT: &str = "MRC.EXPORT";
/// `MRC.IMPORT`: store a chunk on a target.
pub const IMPORT: &str = "MRC.IMPORT";

/// Keys per chunk the coordinator asks for (D10 builder notes).
pub const CHUNK_KEYS: usize = 256;
/// Most keys one `MRC.EXPORT` may ask for.
pub const MAX_EXPORT_COUNT: usize = 1024;
/// Most payload bytes (keys plus values) in a chunk of several entries.
pub const CHUNK_BYTES: usize = 1024 * 1024;
/// Most values (strings plus list items) in a chunk of several entries.
pub const CHUNK_VALUES: usize = 65_536;
/// Longest list that can move at all (M3-G6): alone in its chunk, it must
/// still fit one RESP array, both as the EXPORT reply's item list and inside
/// the flat IMPORT request (`MRC.IMPORT`, epoch, key, `list`, count, items).
pub const MAX_MOVABLE_LIST: usize = MAX_ARRAY_LEN - 5;

const STRING: &str = "string";
const LIST: &str = "list";

/// What a key holds, as it moves.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Value {
    String(Bytes),
    /// Never empty: no list is ever empty (Mini 2 D2b).
    List(VecDeque<Bytes>),
}

/// One key with its whole value (D10: values are copied whole).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    pub key: Bytes,
    pub value: Value,
}

impl Entry {
    /// Payload bytes, for [`CHUNK_BYTES`].
    pub fn bytes(&self) -> usize {
        self.key.len() + value_bytes(&self.value)
    }

    /// Values, for [`CHUNK_VALUES`].
    pub fn values(&self) -> usize {
        value_count(&self.value)
    }
}

/// Payload bytes of a value.
pub fn value_bytes(value: &Value) -> usize {
    match value {
        Value::String(value) => value.len(),
        Value::List(items) => items.iter().map(Bytes::len).sum(),
    }
}

/// Values in a value: 1 for a string, its length for a list.
pub fn value_count(value: &Value) -> usize {
    match value {
        Value::String(_) => 1,
        Value::List(items) => items.len(),
    }
}

/// Whether a value fits the wire at all (M3-G6). A string always does: it
/// arrived through the same 512 MB limit.
pub fn is_movable(value: &Value) -> bool {
    value_count(value) <= MAX_MOVABLE_LIST
}

/// Decides how many entries go in one chunk: it stops before the entry that
/// would exceed the key count, [`CHUNK_BYTES`] or [`CHUNK_VALUES`]. The first
/// entry always fits, so a chunk is never empty and a value too big for the
/// limits still moves, alone.
#[derive(Debug)]
pub struct ChunkLimit {
    max_keys: usize,
    keys: usize,
    bytes: usize,
    values: usize,
}

impl ChunkLimit {
    /// At most `max_keys` keys, and at least one.
    pub fn new(max_keys: usize) -> Self {
        Self {
            max_keys: max_keys.max(1),
            keys: 0,
            bytes: 0,
            values: 0,
        }
    }

    /// Whether an entry of this size still fits; if so it is counted.
    pub fn admit(&mut self, bytes: usize, values: usize) -> bool {
        if self.keys > 0
            && (self.keys >= self.max_keys
                || self.bytes.saturating_add(bytes) > CHUNK_BYTES
                || self.values.saturating_add(values) > CHUNK_VALUES)
        {
            return false;
        }
        self.keys += 1;
        self.bytes = self.bytes.saturating_add(bytes);
        self.values = self.values.saturating_add(values);
        true
    }
}

/// Why transfer arguments or a reply were refused.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum TransferError {
    #[error("wrong number of arguments")]
    Arity,
    #[error("{0}")]
    Invalid(&'static str),
    #[error("error reply: {0}")]
    ErrorReply(String),
}

impl TransferError {
    /// The error reply to `command` (e.g. `mrc.export`, lower case).
    pub fn to_frame(&self, command: &str) -> Frame {
        match self {
            Self::Arity => wrong_arity(command),
            other => Frame::Error(format!("ERR {command}: {other}").into()),
        }
    }
}

fn invalid<T>(reason: &'static str) -> Result<T, TransferError> {
    Err(TransferError::Invalid(reason))
}

/// An epoch of a ring being moved to: at least 1.
fn epoch(raw: &Bytes) -> Result<i64, TransferError> {
    match parse_integer(raw) {
        Some(epoch) if epoch >= 1 => Ok(epoch),
        _ => invalid("epoch must be an integer of at least 1"),
    }
}

/// `MRC.EXPORT <epoch> <cursor> <count>`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExportRequest {
    /// The epoch the source is frozen for.
    pub epoch: i64,
    /// Where in the snapshot the chunk starts.
    pub cursor: u64,
    /// At most this many keys, 1..=[`MAX_EXPORT_COUNT`].
    pub count: usize,
}

impl ExportRequest {
    pub fn to_args(&self) -> Vec<Bytes> {
        vec![
            Bytes::from_static(EXPORT.as_bytes()),
            self.epoch.to_string().into(),
            self.cursor.to_string().into(),
            self.count.to_string().into(),
        ]
    }

    /// Read the arguments after the command's name.
    pub fn parse(args: &[Bytes]) -> Result<Self, TransferError> {
        let [epoch_arg, cursor, count] = args else {
            return Err(TransferError::Arity);
        };
        let epoch = epoch(epoch_arg)?;
        let Some(cursor) = parse_integer(cursor).and_then(|c| u64::try_from(c).ok()) else {
            return invalid("cursor must be an integer of at least 0");
        };
        let count = match parse_integer(count).and_then(|c| usize::try_from(c).ok()) {
            Some(count) if (1..=MAX_EXPORT_COUNT).contains(&count) => count,
            _ => return invalid("count must be an integer from 1 to 1024"),
        };
        Ok(Self {
            epoch,
            cursor,
            count,
        })
    }
}

/// The reply to `MRC.EXPORT`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Chunk {
    /// The cursor of the next chunk; 0 when this one ends the snapshot.
    pub next: u64,
    pub entries: Vec<Entry>,
}

impl Chunk {
    pub fn to_frame(&self) -> Frame {
        let entries = self.entries.iter().map(entry_frame).collect();
        Frame::Array(vec![
            Frame::Integer(i64::try_from(self.next).unwrap_or(i64::MAX)),
            Frame::Array(entries),
        ])
    }

    /// Read a reply to `MRC.EXPORT`, refusing anything [`Chunk::to_frame`]
    /// cannot produce from a valid snapshot: an empty chunk is only the end of
    /// an empty snapshot, and no key appears twice.
    pub fn from_frame(frame: &Frame) -> Result<Self, TransferError> {
        let items = match frame {
            Frame::Array(items) => items.as_slice(),
            Frame::Error(text) => {
                let text = String::from_utf8_lossy(text).into_owned();
                return Err(TransferError::ErrorReply(text));
            }
            _ => return invalid("not a [next, [entry...]] array"),
        };
        let [Frame::Integer(next), Frame::Array(entries)] = items else {
            return invalid("not a [next, [entry...]] array");
        };
        let Ok(next) = u64::try_from(*next) else {
            return invalid("negative cursor");
        };
        if entries.is_empty() && next != 0 {
            return invalid("an empty chunk that is not the end");
        }
        if entries.len() > MAX_EXPORT_COUNT {
            return invalid("too many entries");
        }
        let entries = entries
            .iter()
            .map(parse_entry_frame)
            .collect::<Result<Vec<_>, _>>()?;
        check_unique(&entries)?;
        Ok(Self { next, entries })
    }
}

fn entry_frame(entry: &Entry) -> Frame {
    let (kind, value) = match &entry.value {
        Value::String(value) => (STRING, Frame::Bulk(value.clone())),
        Value::List(items) => (
            LIST,
            Frame::Array(items.iter().cloned().map(Frame::Bulk).collect()),
        ),
    };
    Frame::Array(vec![
        Frame::Bulk(entry.key.clone()),
        Frame::Bulk(Bytes::from_static(kind.as_bytes())),
        value,
    ])
}

fn parse_entry_frame(frame: &Frame) -> Result<Entry, TransferError> {
    let Frame::Array(parts) = frame else {
        return invalid("an entry is not a [key, type, value] array");
    };
    let [Frame::Bulk(key), Frame::Bulk(kind), value] = parts.as_slice() else {
        return invalid("an entry is not a [key, type, value] array");
    };
    let value = match (&kind[..], value) {
        (b"string", Frame::Bulk(value)) => Value::String(value.clone()),
        (b"list", Frame::Array(items)) if !items.is_empty() => Value::List(
            items
                .iter()
                .map(|item| match item {
                    Frame::Bulk(item) => Ok(item.clone()),
                    _ => invalid("a list item is not a bulk string"),
                })
                .collect::<Result<_, _>>()?,
        ),
        (b"list", Frame::Array(_)) => return invalid("an empty list"),
        _ => return invalid("an entry's type and value do not match"),
    };
    Ok(Entry {
        key: key.clone(),
        value,
    })
}

fn check_unique(entries: &[Entry]) -> Result<(), TransferError> {
    let mut seen = HashSet::with_capacity(entries.len());
    if entries.iter().all(|entry| seen.insert(&entry.key)) {
        Ok(())
    } else {
        invalid("a key appears twice")
    }
}

/// `MRC.IMPORT <epoch> <entry>...`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImportRequest {
    /// The epoch of the ring the target will own these keys under.
    pub epoch: i64,
    /// At least one; no key twice.
    pub entries: Vec<Entry>,
}

impl ImportRequest {
    pub fn to_args(&self) -> Vec<Bytes> {
        let mut args = vec![
            Bytes::from_static(IMPORT.as_bytes()),
            self.epoch.to_string().into(),
        ];
        for entry in &self.entries {
            args.push(entry.key.clone());
            match &entry.value {
                Value::String(value) => {
                    args.push(Bytes::from_static(STRING.as_bytes()));
                    args.push(value.clone());
                }
                Value::List(items) => {
                    args.push(Bytes::from_static(LIST.as_bytes()));
                    args.push(items.len().to_string().into());
                    args.extend(items.iter().cloned());
                }
            }
        }
        args
    }

    /// Read the arguments after the command's name, refusing anything
    /// [`ImportRequest::to_args`] cannot produce.
    pub fn parse(args: &[Bytes]) -> Result<Self, TransferError> {
        let Some((epoch_arg, mut rest)) = args.split_first() else {
            return Err(TransferError::Arity);
        };
        if rest.is_empty() {
            return Err(TransferError::Arity);
        }
        let epoch = epoch(epoch_arg)?;
        let mut entries = Vec::new();
        while !rest.is_empty() {
            let [key, kind, after @ ..] = rest else {
                return Err(TransferError::Arity);
            };
            let (value, after) = match &kind[..] {
                b"string" => {
                    let [value, after @ ..] = after else {
                        return Err(TransferError::Arity);
                    };
                    (Value::String(value.clone()), after)
                }
                b"list" => {
                    let [count, after @ ..] = after else {
                        return Err(TransferError::Arity);
                    };
                    let count = match parse_integer(count).and_then(|n| usize::try_from(n).ok()) {
                        Some(count) if count >= 1 => count,
                        _ => return invalid("a list count must be an integer of at least 1"),
                    };
                    if after.len() < count {
                        return Err(TransferError::Arity);
                    }
                    let (items, after) = after.split_at(count);
                    (Value::List(items.iter().cloned().collect()), after)
                }
                _ => return invalid("a type must be string or list"),
            };
            entries.push(Entry {
                key: key.clone(),
                value,
            });
            rest = after;
        }
        check_unique(&entries)?;
        Ok(Self { epoch, entries })
    }
}

#[cfg(test)]
mod tests {
    use bytes::BytesMut;
    use tokio_util::codec::{Decoder, Encoder};

    use super::*;
    use crate::resp::{ReplyCodec, RespCodec};

    fn b(text: &str) -> Bytes {
        Bytes::copy_from_slice(text.as_bytes())
    }

    fn string(key: &str, value: &str) -> Entry {
        Entry {
            key: b(key),
            value: Value::String(b(value)),
        }
    }

    fn list(key: &str, items: &[&str]) -> Entry {
        Entry {
            key: b(key),
            value: Value::List(items.iter().map(|item| b(item)).collect()),
        }
    }

    fn args(parts: &[&str]) -> Vec<Bytes> {
        parts.iter().map(|part| b(part)).collect()
    }

    fn bulk(text: &str) -> Frame {
        Frame::Bulk(b(text))
    }

    fn entry(key: &str, kind: &str, value: Frame) -> Frame {
        Frame::Array(vec![bulk(key), bulk(kind), value])
    }

    fn chunk_frame(next: i64, entries: Vec<Frame>) -> Frame {
        Frame::Array(vec![Frame::Integer(next), Frame::Array(entries)])
    }

    fn invalid_reply(frame: Frame) -> bool {
        matches!(Chunk::from_frame(&frame), Err(TransferError::Invalid(_)))
    }

    #[test]
    fn export_request_wire_form_is_pinned() {
        let request = ExportRequest {
            epoch: 5,
            cursor: 256,
            count: CHUNK_KEYS,
        };
        assert_eq!(request.to_args(), args(&["MRC.EXPORT", "5", "256", "256"]));
        assert_eq!(ExportRequest::parse(&request.to_args()[1..]), Ok(request));
    }

    #[test]
    fn export_request_is_strict() {
        for parts in [&[][..], &["1", "0"], &["1", "0", "1", "1"]] {
            assert_eq!(
                ExportRequest::parse(&args(parts)),
                Err(TransferError::Arity)
            );
        }
        for parts in [
            ["0", "0", "1"],
            ["x", "0", "1"],
            ["1", "-1", "1"],
            ["1", "01", "1"],
            ["1", "0", "0"],
            ["1", "0", "1025"],
            ["1", "0", "x"],
        ] {
            let refused = ExportRequest::parse(&args(&parts));
            assert!(
                matches!(refused, Err(TransferError::Invalid(_))),
                "{parts:?}"
            );
        }
        let edge = ExportRequest::parse(&args(&["1", "0", "1024"])).unwrap();
        assert_eq!(edge.count, MAX_EXPORT_COUNT);
    }

    #[test]
    fn chunk_wire_form_is_pinned() {
        let chunk = Chunk {
            next: 2,
            entries: vec![string("s", "v"), list("l", &["a", "b"])],
        };
        let mut buf = BytesMut::new();
        RespCodec::new().encode(chunk.to_frame(), &mut buf).unwrap();
        assert_eq!(
            &buf[..],
            b"*2\r\n:2\r\n*2\r\n*3\r\n$1\r\ns\r\n$6\r\nstring\r\n$1\r\nv\r\n\
              *3\r\n$1\r\nl\r\n$4\r\nlist\r\n*2\r\n$1\r\na\r\n$1\r\nb\r\n"
        );
        let decoded = ReplyCodec::new().decode(&mut buf).unwrap().unwrap();
        assert_eq!(Chunk::from_frame(&decoded), Ok(chunk));
    }

    #[test]
    fn chunks_round_trip() {
        for chunk in [
            // The end of an empty snapshot.
            Chunk {
                next: 0,
                entries: vec![],
            },
            Chunk {
                next: 0,
                entries: vec![string("", ""), list("\u{ff}", &[""])],
            },
            Chunk {
                next: u64::try_from(i64::MAX).unwrap(),
                entries: vec![string("k", "v")],
            },
        ] {
            assert_eq!(Chunk::from_frame(&chunk.to_frame()), Ok(chunk));
        }
    }

    #[test]
    fn malformed_chunks_are_refused() {
        let good = || entry("k", "string", bulk("v"));
        for frame in [
            Frame::Simple("OK".into()),
            Frame::Array(vec![]),
            Frame::Array(vec![Frame::Integer(0)]),
            Frame::Array(vec![
                Frame::Integer(0),
                Frame::Array(vec![]),
                Frame::Integer(0),
            ]),
            Frame::Array(vec![Frame::Array(vec![]), Frame::Integer(0)]),
            chunk_frame(-1, vec![good()]),
            // No progress.
            chunk_frame(3, vec![]),
            chunk_frame(0, vec![good(), good()]),
            chunk_frame(0, vec![Frame::Array(vec![bulk("k"), bulk("string")])]),
            chunk_frame(0, vec![bulk("k")]),
            chunk_frame(0, vec![entry("k", "list", bulk("v"))]),
            chunk_frame(0, vec![entry("k", "string", Frame::Array(vec![bulk("v")]))]),
            chunk_frame(0, vec![entry("k", "list", Frame::Array(vec![]))]),
            chunk_frame(
                0,
                vec![entry("k", "list", Frame::Array(vec![Frame::Integer(1)]))],
            ),
            chunk_frame(0, vec![entry("k", "hash", bulk("v"))]),
            chunk_frame(0, vec![entry("k", "STRING", bulk("v"))]),
            chunk_frame(0, vec![entry("k", "string", Frame::NullBulk)]),
            chunk_frame(0, vec![good(); MAX_EXPORT_COUNT + 1]),
        ] {
            assert!(invalid_reply(frame.clone()), "{frame:?}");
        }
        assert_eq!(
            Chunk::from_frame(&Frame::Error("ERR mrc not frozen for epoch 2".into())),
            Err(TransferError::ErrorReply(
                "ERR mrc not frozen for epoch 2".into()
            ))
        );
    }

    #[test]
    fn import_request_wire_form_is_pinned() {
        let request = ImportRequest {
            epoch: 3,
            entries: vec![string("s", "v"), list("l", &["a", "b"])],
        };
        assert_eq!(
            request.to_args(),
            args(&[
                "MRC.IMPORT",
                "3",
                "s",
                "string",
                "v",
                "l",
                "list",
                "2",
                "a",
                "b"
            ])
        );
        assert_eq!(ImportRequest::parse(&request.to_args()[1..]), Ok(request));
    }

    #[test]
    fn import_requests_round_trip() {
        let request = ImportRequest {
            epoch: i64::MAX,
            // Values that look like types or counts are just values.
            entries: vec![
                list("list", &["string", "2", ""]),
                string("string", "list"),
                string("", ""),
            ],
        };
        assert_eq!(ImportRequest::parse(&request.to_args()[1..]), Ok(request));
    }

    #[test]
    fn import_request_is_strict() {
        for parts in [
            &[][..],
            &["1"],
            &["1", "k"],
            &["1", "k", "string"],
            &["1", "k", "list"],
            &["1", "k", "list", "2", "a"],
            &["1", "k", "string", "v", "j"],
            &["1", "k", "string", "v", "j", "string"],
        ] {
            assert_eq!(
                ImportRequest::parse(&args(parts)),
                Err(TransferError::Arity),
                "{parts:?}"
            );
        }
        for parts in [
            &["0", "k", "string", "v"][..],
            &["x", "k", "string", "v"],
            &["1", "k", "hash", "v"],
            &["1", "k", "String", "v"],
            &["1", "k", "list", "0"],
            &["1", "k", "list", "-1", "a"],
            &["1", "k", "list", "01", "a"],
            &["1", "k", "list", "x", "a"],
            &["1", "k", "string", "v", "k", "string", "w"],
            &["1", "k", "string", "v", "k", "list", "1", "a"],
        ] {
            let refused = ImportRequest::parse(&args(parts));
            assert!(
                matches!(refused, Err(TransferError::Invalid(_))),
                "{parts:?}"
            );
        }
    }

    #[test]
    fn error_replies() {
        assert_eq!(
            TransferError::Arity.to_frame("mrc.import"),
            Frame::Error("ERR wrong number of arguments for 'mrc.import' command".into())
        );
        assert_eq!(
            TransferError::Invalid("a key appears twice").to_frame("mrc.import"),
            Frame::Error("ERR mrc.import: a key appears twice".into())
        );
    }

    #[test]
    fn sizes() {
        assert_eq!(
            (string("key", "value").bytes(), string("k", "").values()),
            (8, 1)
        );
        let l = list("k", &["ab", "c", ""]);
        assert_eq!((l.bytes(), l.values()), (4, 3));
        assert!(is_movable(&l.value));
        let longest = Value::List(VecDeque::from(vec![Bytes::new(); MAX_MOVABLE_LIST]));
        assert!(is_movable(&longest));
        let too_long = Value::List(VecDeque::from(vec![Bytes::new(); MAX_MOVABLE_LIST + 1]));
        assert!(!is_movable(&too_long));
    }

    #[test]
    fn the_longest_movable_list_fits_one_import_request() {
        let entry = Entry {
            key: b("k"),
            value: Value::List(VecDeque::from(vec![Bytes::new(); MAX_MOVABLE_LIST])),
        };
        let request = ImportRequest {
            epoch: 1,
            entries: vec![entry],
        };
        assert_eq!(request.to_args().len(), MAX_ARRAY_LEN);
    }

    #[test]
    fn a_chunk_stops_at_the_key_count() {
        let mut limit = ChunkLimit::new(3);
        assert_eq!((0..5).filter(|_| limit.admit(1, 1)).count(), 3);
        // A count of 0 still lets one key through: a chunk is never empty.
        let mut limit = ChunkLimit::new(0);
        assert!(limit.admit(1, 1));
        assert!(!limit.admit(1, 1));
    }

    #[test]
    fn a_chunk_stops_before_the_byte_limit() {
        let mut limit = ChunkLimit::new(CHUNK_KEYS);
        assert!(limit.admit(CHUNK_BYTES - 10, 1));
        assert!(limit.admit(10, 1)); // exactly at the limit
        assert!(!limit.admit(1, 1));
    }

    #[test]
    fn a_chunk_stops_before_the_value_limit() {
        let mut limit = ChunkLimit::new(CHUNK_KEYS);
        assert!(limit.admit(1, CHUNK_VALUES - 1));
        assert!(limit.admit(1, 1));
        assert!(!limit.admit(1, 1));
    }

    #[test]
    fn an_entry_too_big_for_the_limits_goes_alone() {
        let huge = (CHUNK_BYTES * 3, CHUNK_VALUES * 3);
        let mut limit = ChunkLimit::new(CHUNK_KEYS);
        assert!(limit.admit(huge.0, huge.1));
        assert!(!limit.admit(1, 1));
        // Behind a small entry it waits for the next chunk...
        let mut limit = ChunkLimit::new(CHUNK_KEYS);
        assert!(limit.admit(1, 1));
        assert!(!limit.admit(huge.0, huge.1));
        // ...where it is first, and fits.
        let mut limit = ChunkLimit::new(CHUNK_KEYS);
        assert!(limit.admit(usize::MAX, usize::MAX));
        assert!(!limit.admit(0, 0));
    }
}
