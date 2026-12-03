//! Command table (Mini 2 D6b): one entry per data command, mapping its name
//! to a parser that checks arity and builds a [`Command`]. Adding a command is
//! one table entry plus its logic in the node's core.
//!
//! Shared by the node and (from M1) the router (D2.1), so both check arity
//! and word their errors identically and can never disagree about whether a
//! command is valid.

use bytes::Bytes;

use crate::resp::{self, Frame};

/// Redis's reply to an argument that must be an integer and is not (or does
/// not fit an `i64`).
pub(crate) const NOT_AN_INTEGER: &str = "ERR value is not an integer or out of range";

/// Longest command name echoed in an "unknown command" error (Redis `%.128s`).
const MAX_ECHOED_NAME_BYTES: usize = 128;

/// Longest slice of arguments, quotes included, echoed in that error.
const MAX_ECHOED_ARGS_BYTES: usize = 128;

/// A validated, data-touching command. Arity and syntax were checked by
/// [`parse`] (Mini 2 D1c), so every variant here is well-formed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    Get {
        key: Bytes,
    },
    Set {
        key: Bytes,
        value: Bytes,
    },
    /// At least one key; a key listed twice counts twice (as Redis).
    Exists {
        keys: Vec<Bytes>,
    },
    /// LPUSH / RPUSH with at least one value.
    Push {
        key: Bytes,
        side: Side,
        values: Vec<Bytes>,
    },
    /// LLEN: the length of the list at `key`.
    Llen {
        key: Bytes,
    },
    /// LRANGE: elements `start..=stop` of the list at `key`, as given by the
    /// client (negative counts from the end; normalized by the node).
    Lrange {
        key: Bytes,
        start: i64,
        stop: i64,
    },
}

impl Command {
    /// Every key the command touches, in order, repeats included: what a
    /// node checks ownership of (D9a) and a router routes by.
    pub fn keys(&self) -> &[Bytes] {
        match self {
            Self::Get { key }
            | Self::Set { key, .. }
            | Self::Push { key, .. }
            | Self::Llen { key }
            | Self::Lrange { key, .. } => std::slice::from_ref(key),
            Self::Exists { keys } => keys,
        }
    }

    /// The command as arguments, name first: what a router sends to a node.
    /// Parsing them gives the same command back.
    pub fn into_args(self) -> Vec<Bytes> {
        let word = |text: &'static str| Bytes::from_static(text.as_bytes());
        match self {
            Self::Get { key } => vec![word("GET"), key],
            Self::Set { key, value } => vec![word("SET"), key, value],
            Self::Exists { keys } => [vec![word("EXISTS")], keys].concat(),
            Self::Push { key, side, values } => {
                let name = match side {
                    Side::Left => "LPUSH",
                    Side::Right => "RPUSH",
                };
                [vec![word(name), key], values].concat()
            }
            Self::Llen { key } => vec![word("LLEN"), key],
            Self::Lrange { key, start, stop } => vec![
                word("LRANGE"),
                key,
                start.to_string().into(),
                stop.to_string().into(),
            ],
        }
    }
}

/// Which end of a list a command works on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Side {
    Left,
    Right,
}

/// Why a parser refused its arguments.
#[derive(Debug, PartialEq, Eq)]
enum Reject {
    /// Wrong argument count: the standard arity error.
    Arity,
    /// Any other error, sent as is.
    Reply(Frame),
}

/// Builds a command from the arguments after its name.
type Parser = fn(&[Bytes]) -> Result<Command, Reject>;

/// Command name (upper case) → parser. PING and SELECT are not here: they
/// need no data and are answered without reaching the node's actor (Mini 2
/// D1b). BLPOP / BRPOP are gone from this mini (D1), so they get the standard
/// unknown-command error.
const TABLE: &[(&str, Parser)] = &[
    ("GET", |args| match args {
        [key] => Ok(Command::Get { key: key.clone() }),
        _ => Err(Reject::Arity),
    }),
    // SET takes no options (spec), so exactly key and value.
    ("SET", |args| match args {
        [key, value] => Ok(Command::Set {
            key: key.clone(),
            value: value.clone(),
        }),
        _ => Err(Reject::Arity),
    }),
    ("EXISTS", |args| match args {
        [] => Err(Reject::Arity),
        keys => Ok(Command::Exists {
            keys: keys.to_vec(),
        }),
    }),
    ("LPUSH", |args| parse_push(args, Side::Left)),
    ("RPUSH", |args| parse_push(args, Side::Right)),
    ("LLEN", |args| match args {
        [key] => Ok(Command::Llen { key: key.clone() }),
        _ => Err(Reject::Arity),
    }),
    ("LRANGE", parse_lrange),
];

/// `LRANGE key start stop`. As in Redis: arity first, then `start`, then
/// `stop` must be integers (`string2ll`). The key's type is checked later, by
/// the node, so an index error wins over WRONGTYPE, as in Redis.
fn parse_lrange(args: &[Bytes]) -> Result<Command, Reject> {
    let [key, start, stop] = args else {
        return Err(Reject::Arity);
    };
    let index = |raw: &Bytes| {
        resp::parse_integer(raw).ok_or_else(|| Reject::Reply(Frame::Error(NOT_AN_INTEGER.into())))
    };
    Ok(Command::Lrange {
        key: key.clone(),
        start: index(start)?,
        stop: index(stop)?,
    })
}

/// `LPUSH|RPUSH key value [value ...]`
fn parse_push(args: &[Bytes], side: Side) -> Result<Command, Reject> {
    match args {
        [key, values @ ..] if !values.is_empty() => Ok(Command::Push {
            key: key.clone(),
            side,
            values: values.to_vec(),
        }),
        _ => Err(Reject::Arity),
    }
}

/// Turn a raw argument list into a command, or the error reply to send.
pub fn parse(args: &[Bytes]) -> Result<Command, Frame> {
    let Some((name, rest)) = args.split_first() else {
        return Err(Frame::Error("ERR empty command".into()));
    };
    let Some((entry_name, parser)) = TABLE
        .iter()
        .find(|(entry, _)| name.eq_ignore_ascii_case(entry.as_bytes()))
    else {
        return Err(unknown_command(name, rest));
    };
    parser(rest).map_err(|reject| match reject {
        Reject::Arity => wrong_arity(&entry_name.to_ascii_lowercase()),
        Reject::Reply(frame) => frame,
    })
}

pub(crate) fn wrong_arity(command: &str) -> Frame {
    Frame::Error(format!("ERR wrong number of arguments for '{command}' command").into())
}

/// Redis 8's error, byte for byte (Mini 2 D3k): `unknown command 'x'`,
/// followed by `, with args beginning with: 'a' 'b' ` when there are args.
/// As in Redis, the name and args are echoed raw and read as C strings (cut
/// at a NUL byte); the name is capped at 128 bytes and the args share a
/// 128-byte budget, quotes included. The encoder turns CR/LF into spaces, as
/// Redis.
pub(crate) fn unknown_command(name: &Bytes, args: &[Bytes]) -> Frame {
    let mut msg = b"ERR unknown command '".to_vec();
    msg.extend_from_slice(c_str(name, MAX_ECHOED_NAME_BYTES));
    msg.push(b'\'');
    if !args.is_empty() {
        msg.extend_from_slice(b", with args beginning with: ");
        let mut echoed = 0;
        for arg in args {
            if echoed >= MAX_ECHOED_ARGS_BYTES {
                break;
            }
            let shown = c_str(arg, MAX_ECHOED_ARGS_BYTES - echoed);
            msg.push(b'\'');
            msg.extend_from_slice(shown);
            msg.extend_from_slice(b"' ");
            echoed += shown.len() + 3;
        }
    }
    Frame::Error(msg.into())
}

/// C's `%.*s`: `bytes` up to its first NUL, at most `max` bytes. Only the
/// first `max` bytes are scanned; an argument can be up to 512 MB (Mini 2 D3c).
fn c_str(bytes: &[u8], max: usize) -> &[u8] {
    let head = &bytes[..bytes.len().min(max)];
    let end = head.iter().position(|&b| b == 0).unwrap_or(head.len());
    &head[..end]
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(parts: &[&str]) -> Vec<Bytes> {
        parts
            .iter()
            .map(|p| Bytes::copy_from_slice(p.as_bytes()))
            .collect()
    }

    fn arity_err(name: &str) -> Result<Command, Frame> {
        Err(Frame::Error(
            format!("ERR wrong number of arguments for '{name}' command").into(),
        ))
    }

    #[test]
    fn parses_get() {
        assert_eq!(
            parse(&args(&["GET", "k"])),
            Ok(Command::Get {
                key: Bytes::from_static(b"k")
            })
        );
    }

    #[test]
    fn parses_set() {
        assert_eq!(
            parse(&args(&["SET", "k", "v"])),
            Ok(Command::Set {
                key: Bytes::from_static(b"k"),
                value: Bytes::from_static(b"v"),
            })
        );
    }

    #[test]
    fn parses_exists_with_one_or_many_keys() {
        assert_eq!(
            parse(&args(&["EXISTS", "a"])),
            Ok(Command::Exists { keys: args(&["a"]) })
        );
        assert_eq!(
            parse(&args(&["EXISTS", "a", "b", "a"])),
            Ok(Command::Exists {
                keys: args(&["a", "b", "a"])
            })
        );
    }

    #[test]
    fn parses_pushes() {
        assert_eq!(
            parse(&args(&["LPUSH", "k", "a", "b"])),
            Ok(Command::Push {
                key: Bytes::from_static(b"k"),
                side: Side::Left,
                values: args(&["a", "b"])
            })
        );
        assert_eq!(
            parse(&args(&["rpush", "k", "a"])),
            Ok(Command::Push {
                key: Bytes::from_static(b"k"),
                side: Side::Right,
                values: args(&["a"])
            })
        );
    }

    #[test]
    fn into_args_parses_back_to_the_same_command() {
        for parts in [
            &["GET", "k"][..],
            &["SET", "k", "v"],
            &["SET", "k", ""],
            &["EXISTS", "a"],
            &["EXISTS", "a", "b", "a"],
            &["LPUSH", "k", "a"],
            &["RPUSH", "k", "a", "b", "a"],
            &["LLEN", "k"],
            &["LRANGE", "k", "0", "-1"],
            &["LRANGE", "k", "-9223372036854775808", "9223372036854775807"],
        ] {
            let command = parse(&args(parts)).unwrap();
            assert_eq!(command.clone().into_args(), args(parts));
            assert_eq!(parse(&command.clone().into_args()), Ok(command));
        }
        let raw = Bytes::from_static(b"\r\n\x00\xff");
        let command = Command::Set {
            key: raw.clone(),
            value: raw,
        };
        assert_eq!(parse(&command.clone().into_args()), Ok(command));
    }

    #[test]
    fn push_needs_a_key_and_at_least_one_value() {
        assert_eq!(parse(&args(&["LPUSH"])), arity_err("lpush"));
        assert_eq!(parse(&args(&["LPUSH", "k"])), arity_err("lpush"));
        assert_eq!(parse(&args(&["RPUSH"])), arity_err("rpush"));
        assert_eq!(parse(&args(&["RPUSH", "k"])), arity_err("rpush"));
    }

    #[test]
    fn parses_llen() {
        assert_eq!(
            parse(&args(&["LLEN", "k"])),
            Ok(Command::Llen {
                key: Bytes::from_static(b"k")
            })
        );
        assert!(parse(&args(&["llen", "k"])).is_ok());
    }

    #[test]
    fn llen_takes_exactly_one_key() {
        assert_eq!(parse(&args(&["LLEN"])), arity_err("llen"));
        assert_eq!(parse(&args(&["LLEN", "a", "b"])), arity_err("llen"));
    }

    fn lrange(start: i64, stop: i64) -> Result<Command, Frame> {
        Ok(Command::Lrange {
            key: Bytes::from_static(b"k"),
            start,
            stop,
        })
    }

    #[test]
    fn parses_lrange() {
        assert_eq!(parse(&args(&["LRANGE", "k", "0", "-1"])), lrange(0, -1));
        assert_eq!(parse(&args(&["lrange", "k", "-3", "2"])), lrange(-3, 2));
        assert_eq!(
            parse(&args(&[
                "LRANGE",
                "k",
                "-9223372036854775808",
                "9223372036854775807"
            ])),
            lrange(i64::MIN, i64::MAX)
        );
    }

    #[test]
    fn lrange_takes_a_key_and_two_indices() {
        assert_eq!(parse(&args(&["LRANGE"])), arity_err("lrange"));
        assert_eq!(parse(&args(&["LRANGE", "k"])), arity_err("lrange"));
        assert_eq!(parse(&args(&["LRANGE", "k", "0"])), arity_err("lrange"));
        assert_eq!(
            parse(&args(&["LRANGE", "k", "0", "1", "2"])),
            arity_err("lrange")
        );
    }

    #[test]
    fn arity_is_checked_before_the_indices() {
        assert_eq!(parse(&args(&["LRANGE", "k", "x"])), arity_err("lrange"));
    }

    #[test]
    fn lrange_indices_must_be_strict_integers() {
        let not_int = Err(Frame::Error(NOT_AN_INTEGER.into()));
        // As Redis's string2ll (Mini 2 D3k): no spaces, `+`, leading zeros, `-0`
        // or decimals, and it must fit an i64.
        for bad in [
            "x",
            "",
            "1.5",
            " 1",
            "1 ",
            "+1",
            "01",
            "-0",
            "1e3",
            "9223372036854775808",
        ] {
            assert_eq!(
                parse(&args(&["LRANGE", "k", bad, "0"])),
                not_int,
                "start {bad:?}"
            );
            assert_eq!(
                parse(&args(&["LRANGE", "k", "0", bad])),
                not_int,
                "stop {bad:?}"
            );
        }
    }

    #[test]
    fn command_names_are_case_insensitive() {
        assert!(parse(&args(&["get", "k"])).is_ok());
        assert!(parse(&args(&["SeT", "k", "v"])).is_ok());
        assert!(parse(&args(&["exists", "k"])).is_ok());
    }

    #[test]
    fn wrong_argument_counts_are_arity_errors() {
        assert_eq!(parse(&args(&["GET"])), arity_err("get"));
        assert_eq!(parse(&args(&["GET", "a", "b"])), arity_err("get"));
        assert_eq!(parse(&args(&["SET"])), arity_err("set"));
        assert_eq!(parse(&args(&["SET", "k"])), arity_err("set"));
        assert_eq!(parse(&args(&["SET", "k", "v", "extra"])), arity_err("set"));
        assert_eq!(parse(&args(&["EXISTS"])), arity_err("exists"));
    }

    #[test]
    fn set_options_are_not_supported() {
        assert_eq!(
            parse(&args(&["SET", "k", "v", "EX", "10"])),
            arity_err("set")
        );
    }

    #[test]
    fn unknown_command_echoes_name_and_args() {
        assert_eq!(
            parse(&args(&["FOO", "a", "b"])),
            Err(Frame::Error(
                "ERR unknown command 'FOO', with args beginning with: 'a' 'b' ".into()
            ))
        );
        // Redis 8: no suffix without args (Mini 2 BUG-005).
        assert_eq!(
            parse(&args(&["FOO"])),
            Err(Frame::Error("ERR unknown command 'FOO'".into()))
        );
    }

    #[test]
    fn blocking_pops_are_unknown_commands() {
        // Gone from this mini entirely (spec, D1).
        assert_eq!(
            parse(&args(&["BLPOP", "k", "0"])),
            Err(Frame::Error(
                "ERR unknown command 'BLPOP', with args beginning with: 'k' '0' ".into()
            ))
        );
        assert_eq!(
            parse(&args(&["brpop", "k", "0"])),
            Err(Frame::Error(
                "ERR unknown command 'brpop', with args beginning with: 'k' '0' ".into()
            ))
        );
    }

    #[test]
    fn internal_commands_are_unknown_to_the_client_parser() {
        // D3: a client sending an MRC.* command gets the standard error.
        assert_eq!(
            parse(&args(&["MRC.INFO"])),
            Err(Frame::Error("ERR unknown command 'MRC.INFO'".into()))
        );
    }

    #[test]
    fn unknown_command_name_is_capped_at_128_bytes() {
        let name = Bytes::from(vec![b'x'; 10_000]);
        let expected = format!("ERR unknown command '{}'", "x".repeat(128));
        assert_eq!(parse(&[name]), Err(Frame::Error(expected.into())));
    }

    #[test]
    fn echoed_args_are_bounded() {
        let long = "x".repeat(10_000);
        let Err(Frame::Error(msg)) = parse(&args(&["FOO", &long, &long])) else {
            panic!("expected an error frame");
        };
        // Prefix + at most 128 echoed bytes (+ quoting overhead, lossy UTF-8 slack).
        assert!(msg.len() < 400, "{}", msg.len());
    }

    #[test]
    fn keys_are_every_key_in_order_with_repeats() {
        for (parts, keys) in [
            (&["GET", "a"][..], &["a"][..]),
            (&["SET", "a", "v"], &["a"]),
            (&["RPUSH", "a", "x", "y"], &["a"]),
            (&["LPUSH", "a", "x"], &["a"]),
            (&["LLEN", "a"], &["a"]),
            (&["LRANGE", "a", "0", "-1"], &["a"]),
            (&["EXISTS", "b", "a", "b"], &["b", "a", "b"]),
        ] {
            let command = parse(&args(parts)).unwrap();
            assert_eq!(command.keys(), args(keys), "{parts:?}");
        }
    }
}
