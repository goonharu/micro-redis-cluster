//! SELECT / PING and commands that no longer exist, over real TCP (D2.4, S1).
// Allowed in test files only (Mini 2 D3h).
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use common::{Client, NOT_INT, OK, start};

/// The SELECT errors, byte for byte as on the wire (S13).
const SELECT_NOT_ZERO: &str = "-ERR SELECT is not allowed in cluster mode\r\n";
const SELECT_OUT_OF_RANGE: &str =
    "-ERR value is out of range, value must between -2147483648 and 2147483647\r\n";

#[tokio::test]
async fn select_zero_succeeds_at_any_point_d2_4() {
    let addr = start().await;
    let mut c = Client::connect(addr).await;
    c.cmd(&["SELECT", "0"], OK).await;
    c.cmd(&["SET", "k", "v"], OK).await;
    c.cmd(&["SELECT", "0"], OK).await;
    c.cmd(&["select", "0"], OK).await;
    // Still the same (only) database.
    c.cmd(&["GET", "k"], "$1\r\nv\r\n").await;
}

#[tokio::test]
async fn select_any_other_index_is_an_error_and_changes_nothing_s1() {
    let addr = start().await;
    let mut c = Client::connect(addr).await;
    c.cmd(&["SET", "k", "v"], OK).await;
    for index in ["1", "15", "16", "-1", "2147483647", "-2147483648"] {
        c.cmd(&["SELECT", index], SELECT_NOT_ZERO).await;
    }
    for index in [
        "2147483648",
        "-2147483649",
        "5000000000",
        "9223372036854775807",
        "-9223372036854775808",
    ] {
        c.cmd(&["SELECT", index], SELECT_OUT_OF_RANGE).await;
    }
    c.cmd(&["GET", "k"], "$1\r\nv\r\n").await;
}

#[tokio::test]
async fn select_argument_errors() {
    let addr = start().await;
    let mut c = Client::connect(addr).await;
    for bad in [
        "abc",
        "00",
        "-0",
        "+0",
        "0.0",
        "9223372036854775808",
        "-9223372036854775809",
    ] {
        c.cmd(&["SELECT", bad], NOT_INT).await;
    }
    let arity = "-ERR wrong number of arguments for 'select' command\r\n";
    c.cmd(&["SELECT"], arity).await;
    c.cmd(&["SELECT", "0", "0"], arity).await;
    c.cmd(&["SELECT", "0"], OK).await;
}

#[tokio::test]
async fn ping_works_with_and_without_a_message() {
    let addr = start().await;
    let mut c = Client::connect(addr).await;
    c.cmd(&["PING"], "+PONG\r\n").await;
    c.cmd(&["PING", "hello"], "$5\r\nhello\r\n").await;
    c.cmd(
        &["PING", "a", "b"],
        "-ERR wrong number of arguments for 'ping' command\r\n",
    )
    .await;
}

#[tokio::test]
async fn blocking_pops_are_unknown_commands() {
    // Gone from this mini entirely (spec, D1).
    let addr = start().await;
    let mut c = Client::connect(addr).await;
    c.cmd(&["RPUSH", "l", "a"], ":1\r\n").await;
    c.cmd(
        &["BLPOP", "l", "0"],
        "-ERR unknown command 'BLPOP', with args beginning with: 'l' '0' \r\n",
    )
    .await;
    c.cmd(
        &["BRPOP", "l", "0"],
        "-ERR unknown command 'BRPOP', with args beginning with: 'l' '0' \r\n",
    )
    .await;
    // The element is still there.
    c.cmd(&["LLEN", "l"], ":1\r\n").await;
}

#[tokio::test]
async fn mrc_info_describes_the_node_d6d() {
    let addr = start().await;
    let pid = std::process::id();
    let info = |keys: usize| {
        let text =
            format!("role:node\r\naddr:{addr}\r\nid:\r\nepoch:0\r\npid:{pid}\r\nkeys:{keys}\r\n");
        format!("${}\r\n{text}\r\n", text.len())
    };
    let mut c = Client::connect(addr).await;
    c.cmd(&["MRC.INFO"], &info(0)).await;
    c.cmd(&["SET", "a", "1"], OK).await;
    c.cmd(&["SET", "a", "2"], OK).await;
    c.cmd(&["RPUSH", "l", "x", "y"], ":2\r\n").await;
    c.cmd(&["mrc.info"], &info(2)).await;
    c.cmd(
        &["MRC.INFO", "x"],
        "-ERR wrong number of arguments for 'mrc.info' command\r\n",
    )
    .await;
}

#[tokio::test]
async fn other_internal_commands_are_unknown_to_a_node() {
    let addr = start().await;
    let mut c = Client::connect(addr).await;
    for name in ["MRC.RING", "MRC.STATUS", "MRC.FOO"] {
        c.cmd(&[name], &format!("-ERR unknown command '{name}'\r\n"))
            .await;
    }
}

#[tokio::test]
async fn setring_installs_a_ring_that_mrc_info_shows_d8() {
    let addr = start().await;
    let id = addr.to_string();
    let other = "127.0.0.1:1";
    let pid = std::process::id();
    let info = |id: &str, epoch: i64| {
        let text = format!(
            "role:node\r\naddr:{addr}\r\nid:{id}\r\nepoch:{epoch}\r\npid:{pid}\r\nkeys:0\r\n"
        );
        format!("${}\r\n{text}\r\n", text.len())
    };
    let mut c = Client::connect(addr).await;
    c.cmd(&["MRC.INFO"], &info("", 0)).await;
    c.cmd(&["MRC.SETRING", &id, "2", "100", other, &id], ":2\r\n")
        .await;
    c.cmd(&["MRC.INFO"], &info(&id, 2)).await;
    // Older: no change; the reply is the node's epoch.
    c.cmd(&["mrc.setring", &id, "1", "100", &id], ":2\r\n")
        .await;
    // Another ID: refused, no change.
    c.cmd(
        &["MRC.SETRING", other, "3", "100", other],
        &format!("-ERR mrc id is {id}, not {other}\r\n"),
    )
    .await;
    c.cmd(&["MRC.INFO"], &info(&id, 2)).await;
    // Malformed: answered by the session rules.
    c.cmd(
        &["MRC.SETRING", &id, "3", "100"],
        "-ERR wrong number of arguments for 'mrc.setring' command\r\n",
    )
    .await;
    c.cmd(&["MRC.INFO"], &info(&id, 2)).await;
}
