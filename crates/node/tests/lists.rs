//! LPUSH / RPUSH / LLEN / LRANGE and WRONGTYPE over real TCP (Mini 2's
//! tests/lists.rs without the per-database test, plus LLEN and LRANGE).
// Allowed in test files only (Mini 2 D3h).
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use common::{Client, EMPTY_ARRAY, NOT_INT, OK, WRONGTYPE, bulk_array, start};

#[tokio::test]
async fn push_replies_with_the_list_length() {
    let addr = start().await;
    let mut c = Client::connect(addr).await;
    c.cmd(&["RPUSH", "l", "a"], ":1\r\n").await;
    c.cmd(&["LPUSH", "l", "b"], ":2\r\n").await;
    c.cmd(&["RPUSH", "l", "c", "d", "e"], ":5\r\n").await;
    c.cmd(&["LPUSH", "l", "x", "y"], ":7\r\n").await;
    c.cmd(
        &["LRANGE", "l", "0", "-1"],
        &bulk_array(&["y", "x", "b", "a", "c", "d", "e"]),
    )
    .await;
}

#[tokio::test]
async fn push_on_a_string_key_is_wrongtype_and_keeps_the_connection() {
    let addr = start().await;
    let mut c = Client::connect(addr).await;
    c.cmd(&["SET", "s", "v"], OK).await;
    c.cmd(&["LPUSH", "s", "x"], WRONGTYPE).await;
    c.cmd(&["RPUSH", "s", "x"], WRONGTYPE).await;
    c.cmd(&["GET", "s"], "$1\r\nv\r\n").await;
}

#[tokio::test]
async fn get_on_a_list_key_is_wrongtype() {
    let addr = start().await;
    let mut c = Client::connect(addr).await;
    c.cmd(&["RPUSH", "l", "a"], ":1\r\n").await;
    c.cmd(&["GET", "l"], WRONGTYPE).await;
    c.cmd(&["EXISTS", "l"], ":1\r\n").await;
}

#[tokio::test]
async fn set_overwrites_a_list() {
    let addr = start().await;
    let mut c = Client::connect(addr).await;
    c.cmd(&["RPUSH", "k", "a"], ":1\r\n").await;
    c.cmd(&["SET", "k", "now-a-string"], OK).await;
    c.cmd(&["GET", "k"], "$12\r\nnow-a-string\r\n").await;
    c.cmd(&["LPUSH", "k", "a"], WRONGTYPE).await;
    c.cmd(&["LLEN", "k"], WRONGTYPE).await;
    c.cmd(&["LRANGE", "k", "0", "-1"], WRONGTYPE).await;
}

#[tokio::test]
async fn push_arity_errors() {
    let addr = start().await;
    let mut c = Client::connect(addr).await;
    c.cmd(
        &["LPUSH"],
        "-ERR wrong number of arguments for 'lpush' command\r\n",
    )
    .await;
    c.cmd(
        &["LPUSH", "k"],
        "-ERR wrong number of arguments for 'lpush' command\r\n",
    )
    .await;
    c.cmd(
        &["RPUSH", "k"],
        "-ERR wrong number of arguments for 'rpush' command\r\n",
    )
    .await;
    // Nothing was created by the failed attempts.
    c.cmd(&["EXISTS", "k"], ":0\r\n").await;
}

#[tokio::test]
async fn llen_over_the_wire() {
    let addr = start().await;
    let mut c = Client::connect(addr).await;
    c.cmd(&["LLEN", "l"], ":0\r\n").await;
    c.cmd(&["RPUSH", "l", "a", "b"], ":2\r\n").await;
    c.cmd(&["LPUSH", "l", "z"], ":3\r\n").await;
    c.cmd(&["LLEN", "l"], ":3\r\n").await;
    c.cmd(&["SET", "s", "v"], OK).await;
    c.cmd(&["LLEN", "s"], WRONGTYPE).await;
    c.cmd(
        &["LLEN"],
        "-ERR wrong number of arguments for 'llen' command\r\n",
    )
    .await;
    c.cmd(
        &["LLEN", "a", "b"],
        "-ERR wrong number of arguments for 'llen' command\r\n",
    )
    .await;
}

#[tokio::test]
async fn lrange_follows_the_redis_reference_examples() {
    let addr = start().await;
    let mut c = Client::connect(addr).await;
    c.cmd(&["RPUSH", "l", "one", "two", "three"], ":3\r\n")
        .await;
    c.cmd(&["LRANGE", "l", "0", "0"], &bulk_array(&["one"]))
        .await;
    c.cmd(
        &["LRANGE", "l", "-3", "2"],
        &bulk_array(&["one", "two", "three"]),
    )
    .await;
    c.cmd(
        &["LRANGE", "l", "-100", "100"],
        &bulk_array(&["one", "two", "three"]),
    )
    .await;
    c.cmd(&["LRANGE", "l", "5", "10"], EMPTY_ARRAY).await;
    c.cmd(&["LRANGE", "l", "-2", "-1"], &bulk_array(&["two", "three"]))
        .await;
    c.cmd(&["LRANGE", "l", "2", "1"], EMPTY_ARRAY).await;
}

#[tokio::test]
async fn lrange_of_a_missing_key_is_an_empty_array() {
    let addr = start().await;
    let mut c = Client::connect(addr).await;
    c.cmd(&["LRANGE", "nope", "0", "-1"], EMPTY_ARRAY).await;
    c.cmd(&["EXISTS", "nope"], ":0\r\n").await;
}

#[tokio::test]
async fn lrange_returns_empty_and_binary_elements_intact() {
    let addr = start().await;
    let mut c = Client::connect(addr).await;
    c.cmd(&["RPUSH", "l", "", "a\r\nb"], ":2\r\n").await;
    c.cmd(
        &["LRANGE", "l", "0", "-1"],
        "*2\r\n$0\r\n\r\n$4\r\na\r\nb\r\n",
    )
    .await;
}

#[tokio::test]
async fn lrange_argument_errors() {
    let addr = start().await;
    let mut c = Client::connect(addr).await;
    let arity = "-ERR wrong number of arguments for 'lrange' command\r\n";
    c.cmd(&["LRANGE", "l"], arity).await;
    c.cmd(&["LRANGE", "l", "0"], arity).await;
    c.cmd(&["LRANGE", "l", "0", "1", "2"], arity).await;
    c.cmd(&["LRANGE", "l", "x", "0"], NOT_INT).await;
    c.cmd(&["LRANGE", "l", "0", "1.5"], NOT_INT).await;
    c.cmd(&["LRANGE", "l", "01", "0"], NOT_INT).await;
}

#[tokio::test]
async fn lrange_index_error_wins_over_wrongtype() {
    // Redis parses the indices before it looks the key up.
    let addr = start().await;
    let mut c = Client::connect(addr).await;
    c.cmd(&["SET", "s", "v"], OK).await;
    c.cmd(&["LRANGE", "s", "x", "0"], NOT_INT).await;
    c.cmd(&["LRANGE", "s", "0", "-1"], WRONGTYPE).await;
}

#[tokio::test]
async fn concurrent_pushes_are_all_counted() {
    let addr = start().await;
    let mut tasks = Vec::new();
    for _ in 0..32 {
        tasks.push(tokio::spawn(async move {
            let mut c = Client::connect(addr).await;
            // Each reply is a distinct length; read it ourselves.
            c.line(&["RPUSH", "l", "v"]).await
        }));
    }
    let mut lengths = Vec::new();
    for task in tasks {
        let reply = task.await.unwrap();
        lengths.push(
            reply
                .trim_start_matches(':')
                .trim_end()
                .parse::<u32>()
                .unwrap(),
        );
    }
    lengths.sort_unstable();
    // The actor serializes pushes: lengths 1..=32 each appear exactly once.
    assert_eq!(lengths, (1..=32).collect::<Vec<u32>>());
    let mut c = Client::connect(addr).await;
    c.cmd(&["LLEN", "l"], ":32\r\n").await;
}
