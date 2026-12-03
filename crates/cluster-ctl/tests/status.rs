//! The `cluster-ctl` binary against a cluster in this process.
// Allowed in test files only (Mini 2 D3h).
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::process::{Command, Output};

use mrc_testkit::cluster::Cluster;
use mrc_testkit::proxy::Direction::Replies;
use mrc_testkit::{ask, ok};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

/// Refuses connections at once: no test can be given this port, and nothing
/// listens on it.
const REFUSING: &str = "127.0.0.1:1";

/// Run `cluster-ctl --coordinator <addr> <args>`.
async fn ctl(coordinator: &str, args: &[&str]) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_cluster-ctl"));
    command.args(["--coordinator", coordinator]).args(args);
    tokio::task::spawn_blocking(move || command.output().unwrap())
        .await
        .unwrap()
}

/// The output of a run that succeeded.
fn stdout(out: &Output) -> String {
    assert!(out.status.success(), "{out:?}");
    String::from_utf8(out.stdout.clone()).unwrap()
}

/// Set `k0`..`k99` and return how many belong on each node.
async fn fill(cluster: &Cluster) -> Vec<i64> {
    let mut client = cluster.client(0).await;
    let mut counts = vec![0; cluster.nodes.len()];
    for i in 0..100 {
        let key = format!("k{i}");
        assert_eq!(ask(&mut client, &["SET", &key, "v"]).await, ok());
        counts[cluster.owner(&key)] += 1;
    }
    counts
}

#[tokio::test]
async fn status_shows_the_epoch_and_every_nodes_keys_d6c() {
    let cluster = Cluster::start(3, 1).await;
    let counts = fill(&cluster).await;
    let coordinator = cluster.coordinator.to_string();

    let text = stdout(&ctl(&coordinator, &["status"]).await);
    assert!(
        text.starts_with("epoch:  1\nchange: none\nlast:   none\n"),
        "{text}"
    );
    for (node, keys) in cluster.nodes.iter().zip(&counts) {
        let line = text.lines().find(|line| line.starts_with(&node.id()));
        let shown = line.and_then(|line| line.split_whitespace().last());
        assert_eq!(shown, Some(keys.to_string().as_str()), "{text}");
    }

    let text = stdout(&ctl(&coordinator, &["status", "--json"]).await);
    let status: Value = serde_json::from_str(&text).unwrap();
    let mut nodes: Vec<(String, i64)> = cluster.nodes.iter().map(|n| n.id()).zip(counts).collect();
    nodes.sort();
    let nodes: Vec<Value> = nodes
        .into_iter()
        .map(|(addr, keys)| json!({ "addr": addr, "keys": keys }))
        .collect();
    assert_eq!(
        status,
        json!({ "epoch": 1, "nodes": nodes, "change": null, "last": null })
    );
}

#[tokio::test]
async fn a_silent_node_shows_a_question_mark_d6c() {
    let cluster = Cluster::start(3, 1).await;
    fill(&cluster).await;
    let coordinator = cluster.coordinator.to_string();
    cluster.nodes[1].proxy.hold(Replies);

    let text = stdout(&ctl(&coordinator, &["status"]).await);
    for (i, node) in cluster.nodes.iter().enumerate() {
        let line = text.lines().find(|line| line.starts_with(&node.id()));
        assert_eq!(line.unwrap().ends_with('?'), i == 1, "{text}");
    }
    let text = stdout(&ctl(&coordinator, &["status", "--json"]).await);
    let status: Value = serde_json::from_str(&text).unwrap();
    for node in status["nodes"].as_array().unwrap() {
        let silent = node["addr"] == cluster.nodes[1].id();
        assert_eq!(node["keys"].is_null(), silent, "{text}");
    }

    // It recovers by itself.
    cluster.nodes[1].proxy.release(Replies);
    let text = stdout(&ctl(&coordinator, &["status"]).await);
    assert!(!text.contains('?'), "{text}");
}

#[tokio::test]
async fn without_a_coordinator_it_exits_1() {
    let out = ctl(REFUSING, &["status"]).await;
    assert_eq!(out.status.code(), Some(1));
    assert!(out.stdout.is_empty());
    let text = String::from_utf8(out.stderr).unwrap();
    assert!(text.contains(REFUSING), "{text}");
}

#[tokio::test]
async fn a_bad_reply_exits_1() {
    for raw in [&b"+OK\r\n"[..], b"-ERR no\r\n", b"nonsense\r\n", b""] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let serve = async {
            let (mut conn, _) = listener.accept().await.unwrap();
            let request = b"*1\r\n$10\r\nMRC.STATUS\r\n";
            let mut got = vec![0; request.len()];
            conn.read_exact(&mut got).await.unwrap();
            assert_eq!(got, request);
            conn.write_all(raw).await.unwrap();
        };
        let (out, ()) = tokio::join!(ctl(&addr, &["status"]), serve);
        assert_eq!(out.status.code(), Some(1), "{raw:?}");
        assert!(!out.stderr.is_empty());
    }
}

#[tokio::test]
async fn a_subcommand_is_required() {
    let out = ctl(REFUSING, &[]).await;
    assert!(!out.status.success());
}
