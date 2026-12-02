//! GET / SET / EXISTS over real TCP (the single-database parts of Mini 2's
//! tests/databases.rs, plus multi-key EXISTS).
// Allowed in test files only (Mini 2 D3h).
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use common::{Client, NIL, OK, start};

#[tokio::test]
async fn set_get_exists_over_the_wire() {
    let addr = start().await;
    let mut c = Client::connect(addr).await;
    c.cmd(&["GET", "k"], NIL).await;
    c.cmd(&["EXISTS", "k"], ":0\r\n").await;
    c.cmd(&["SET", "k", "v"], OK).await;
    c.cmd(&["GET", "k"], "$1\r\nv\r\n").await;
    c.cmd(&["SET", "k", "w"], OK).await;
    c.cmd(&["GET", "k"], "$1\r\nw\r\n").await;
}

#[tokio::test]
async fn empty_value_round_trips() {
    let addr = start().await;
    let mut c = Client::connect(addr).await;
    c.cmd(&["SET", "k", ""], OK).await;
    c.cmd(&["GET", "k"], "$0\r\n\r\n").await;
    c.cmd(&["EXISTS", "k"], ":1\r\n").await;
}

#[tokio::test]
async fn multi_key_exists_counts_a_repeated_key_each_time() {
    // S7: a repeated key counts each time; strings and lists both count.
    let addr = start().await;
    let mut c = Client::connect(addr).await;
    c.cmd(&["SET", "s", "v"], OK).await;
    c.cmd(&["RPUSH", "l", "a"], ":1\r\n").await;
    c.cmd(&["EXISTS", "s", "s", "s"], ":3\r\n").await;
    c.cmd(&["EXISTS", "s", "l", "nope", "s", "l"], ":4\r\n")
        .await;
    c.cmd(&["EXISTS", "nope", "nope"], ":0\r\n").await;
}

#[tokio::test]
async fn data_command_arity_errors_keep_the_connection_open() {
    let addr = start().await;
    let mut c = Client::connect(addr).await;
    c.cmd(
        &["GET"],
        "-ERR wrong number of arguments for 'get' command\r\n",
    )
    .await;
    c.cmd(
        &["SET", "k"],
        "-ERR wrong number of arguments for 'set' command\r\n",
    )
    .await;
    c.cmd(
        &["SET", "k", "v", "EX", "10"],
        "-ERR wrong number of arguments for 'set' command\r\n",
    )
    .await;
    c.cmd(
        &["EXISTS"],
        "-ERR wrong number of arguments for 'exists' command\r\n",
    )
    .await;
    c.cmd(&["PING"], "+PONG\r\n").await;
    // Nothing was created by the failed attempts.
    c.cmd(&["EXISTS", "k"], ":0\r\n").await;
}

#[tokio::test]
async fn connections_share_the_node_s_data() {
    let addr = start().await;
    let mut a = Client::connect(addr).await;
    let mut b = Client::connect(addr).await;
    a.cmd(&["SET", "shared", "yes"], OK).await;
    b.cmd(&["GET", "shared"], "$3\r\nyes\r\n").await;
}

#[tokio::test]
async fn many_clients_write_concurrently() {
    let addr = start().await;
    let mut tasks = Vec::new();
    for i in 0..32 {
        tasks.push(tokio::spawn(async move {
            let mut c = Client::connect(addr).await;
            let key = format!("key{i}");
            c.cmd(&["SET", &key, "v"], OK).await;
            c.cmd(&["EXISTS", &key], ":1\r\n").await;
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }
    let mut c = Client::connect(addr).await;
    let keys: Vec<String> = (0..32).map(|i| format!("key{i}")).collect();
    let mut parts = vec!["EXISTS"];
    parts.extend(keys.iter().map(String::as_str));
    c.cmd(&parts, ":32\r\n").await;
}
