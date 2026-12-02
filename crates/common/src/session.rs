//! The rules that need no data (Mini 2 D1c, D4b): PING, SELECT, and handing
//! everything else to the command table. Pure and synchronous, so every rule
//! is unit-testable without sockets or actors.
//!
//! Shared by the node and (from M1) the router (D2.1). With only DB 0 left
//! (S1), Mini 2's per-connection state (the SELECT window and the current DB
//! index) is gone (D2.4), so this is a plain function rather than a struct.

use bytes::Bytes;

use crate::command::{self, Command, NOT_AN_INTEGER, wrong_arity};
use crate::resp::{self, Frame};

/// Reply to `SELECT n` for any 32-bit integer `n` other than 0 (S13, confirmed
/// against Redis 8.10.2 in cluster mode).
pub const SELECT_NOT_ZERO: &str = "ERR SELECT is not allowed in cluster mode";

/// Reply to `SELECT n` for an integer `n` that fits an `i64` but not an `i32`
/// (S13). Redis's own wording, including the missing "be".
pub const SELECT_OUT_OF_RANGE: &str =
    "ERR value is out of range, value must between -2147483648 and 2147483647";

/// What the connection task should do with one command.
#[derive(Debug, PartialEq, Eq)]
pub enum Step {
    /// Answer immediately; nothing goes to a node's actor.
    Reply(Frame),
    /// A validated data command to run on the key's owner.
    Data(Command),
}

/// Decide what to do with one command (as decoded: name, then arguments).
pub fn step(args: &[Bytes]) -> Step {
    let Some((name, rest)) = args.split_first() else {
        // The decoder never yields an empty command; stay defensive anyway.
        return Step::Reply(Frame::Error("ERR empty command".into()));
    };
    if name.eq_ignore_ascii_case(b"PING") {
        return Step::Reply(ping(rest));
    }
    if name.eq_ignore_ascii_case(b"SELECT") {
        return Step::Reply(select(rest));
    }
    match command::parse(args) {
        Ok(command) => Step::Data(command),
        Err(error) => Step::Reply(error),
    }
}

/// `PING [message]` (Mini 2 D1b): `+PONG`, or the message echoed as a bulk
/// string.
fn ping(args: &[Bytes]) -> Frame {
    match args {
        [] => Frame::Simple("PONG".into()),
        [message] => Frame::Bulk(message.clone()),
        _ => wrong_arity("ping"),
    }
}

/// `SELECT index` (S1, D2.4): only DB 0 exists, and selecting it is fine at
/// any point in a session. Checks in Redis's order (S13): arity, then a strict
/// integer (`string2ll`, Mini 2 D3k), then the 32-bit range, then the index
/// itself.
fn select(args: &[Bytes]) -> Frame {
    let [index] = args else {
        return wrong_arity("select");
    };
    match resp::parse_integer(index) {
        None => Frame::Error(NOT_AN_INTEGER.into()),
        Some(n) if i32::try_from(n).is_err() => Frame::Error(SELECT_OUT_OF_RANGE.into()),
        Some(0) => Frame::Simple("OK".into()),
        Some(_) => Frame::Error(SELECT_NOT_ZERO.into()),
    }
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

    fn run(parts: &[&str]) -> Step {
        step(&args(parts))
    }

    fn err(msg: &str) -> Step {
        Step::Reply(Frame::Error(Bytes::copy_from_slice(msg.as_bytes())))
    }

    fn ok() -> Step {
        Step::Reply(Frame::Simple("OK".into()))
    }

    #[test]
    fn select_zero_succeeds() {
        assert_eq!(run(&["SELECT", "0"]), ok());
        assert_eq!(run(&["select", "0"]), ok());
        assert_eq!(run(&["sElEcT", "0"]), ok());
    }

    #[test]
    fn select_zero_succeeds_at_any_point_d2_4() {
        // Mini 2 allowed SELECT only as the first command; that window is
        // gone, and the function holds no state that could reintroduce it.
        assert!(matches!(run(&["SET", "k", "v"]), Step::Data(_)));
        assert_eq!(run(&["SELECT", "0"]), ok());
        assert_eq!(run(&["SELECT", "0"]), ok());
    }

    #[test]
    fn select_any_other_32_bit_index_is_the_cluster_mode_error_s13() {
        let expected = err("ERR SELECT is not allowed in cluster mode");
        for index in ["1", "15", "16", "-1", "2147483647", "-2147483648"] {
            assert_eq!(run(&["SELECT", index]), expected, "{index:?}");
        }
    }

    #[test]
    fn select_outside_the_32_bit_range_is_a_range_error_s13() {
        let expected =
            err("ERR value is out of range, value must between -2147483648 and 2147483647");
        for index in [
            "2147483648",
            "-2147483649",
            "5000000000",
            "9223372036854775807",
            "-9223372036854775808",
        ] {
            assert_eq!(run(&["SELECT", index]), expected, "{index:?}");
        }
    }

    #[test]
    fn select_needs_a_strict_integer() {
        // As Redis's string2ll (Mini 2 D3k, Mini 2 BUG-004).
        for bad in [
            "abc",
            "",
            "0.0",
            "+0",
            " 0",
            "0 ",
            "00",
            "-0",
            "1.5",
            "9223372036854775808",
            "-9223372036854775809",
        ] {
            assert_eq!(run(&["SELECT", bad]), err(NOT_AN_INTEGER), "{bad:?}");
        }
    }

    #[test]
    fn select_takes_exactly_one_argument() {
        let arity = err("ERR wrong number of arguments for 'select' command");
        assert_eq!(run(&["SELECT"]), arity);
        assert_eq!(run(&["SELECT", "0", "0"]), arity);
        // Arity is checked before the index.
        assert_eq!(run(&["SELECT", "x", "y"]), arity);
    }

    #[test]
    fn ping_replies_pong_or_echoes() {
        assert_eq!(run(&["PING"]), Step::Reply(Frame::Simple("PONG".into())));
        assert_eq!(run(&["ping"]), Step::Reply(Frame::Simple("PONG".into())));
        assert_eq!(
            run(&["PING", "x"]),
            Step::Reply(Frame::Bulk(Bytes::from_static(b"x")))
        );
        assert_eq!(
            run(&["PING", "a", "b"]),
            err("ERR wrong number of arguments for 'ping' command")
        );
    }

    #[test]
    fn data_commands_are_forwarded() {
        assert_eq!(
            run(&["SET", "k", "v"]),
            Step::Data(Command::Set {
                key: Bytes::from_static(b"k"),
                value: Bytes::from_static(b"v"),
            })
        );
        assert_eq!(
            run(&["LRANGE", "k", "0", "-1"]),
            Step::Data(Command::Lrange {
                key: Bytes::from_static(b"k"),
                start: 0,
                stop: -1
            })
        );
    }

    #[test]
    fn invalid_data_commands_are_answered_without_forwarding() {
        assert_eq!(
            run(&["GET"]),
            err("ERR wrong number of arguments for 'get' command")
        );
        assert_eq!(run(&["LRANGE", "k", "x", "0"]), err(NOT_AN_INTEGER));
        assert_eq!(run(&["FOO"]), err("ERR unknown command 'FOO'"));
        assert_eq!(run(&["MRC.INFO"]), err("ERR unknown command 'MRC.INFO'"));
    }
}
