//! `cluster-ctl add-node` / `remove-node` against a cluster in this process
//! (M3 step 19): it returns once the change has finished, with the exit codes
//! of D12b.
// Allowed in test files only (Mini 2 D3h).
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::process::{Command, Output};
use std::time::Duration;

use mrc_common::client::Client;
use mrc_common::status::{ClusterStatus, Phase};
use mrc_testkit::cluster::{Cluster, start_node};
use mrc_testkit::proxy::Direction::Requests;
use mrc_testkit::{ask, ok, within};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::time::sleep;

/// Refuses connections at once: no test can be given this port.
const REFUSING: &str = "127.0.0.1:1";

/// Run `cluster-ctl --coordinator <addr> <args>`.
async fn ctl(coordinator: &str, args: &[&str]) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_cluster-ctl"));
    command.args(["--coordinator", coordinator]).args(args);
    tokio::task::spawn_blocking(move || command.output().unwrap())
        .await
        .unwrap()
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8(bytes.to_vec()).unwrap()
}

async fn status(cluster: &Cluster) -> ClusterStatus {
    let mut c = within(Client::connect(cluster.coordinator)).await.unwrap();
    ClusterStatus::from_frame(&ask(&mut c, &["MRC.STATUS"]).await).unwrap()
}

/// Set `k0`..`k99` through the router.
async fn fill(cluster: &Cluster) {
    let mut client = cluster.client(0).await;
    for i in 0..100 {
        let key = format!("k{i}");
        assert_eq!(ask(&mut client, &["SET", &key, "v"]).await, ok());
    }
}

#[tokio::test]
async fn add_then_remove_exit_0_once_finished_d12b() {
    let cluster = Cluster::start(3, 1).await;
    fill(&cluster).await;
    let coordinator = cluster.coordinator.to_string();
    let new = start_node().await;
    let id = new.id();

    let out = ctl(&coordinator, &["add-node", &id]).await;
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    assert_eq!(text(&out.stdout), format!("add-node {id}: finished\n"));
    assert!(out.stderr.is_empty(), "{out:?}");
    // Finished means finished: published, and nothing still running.
    let after = status(&cluster).await;
    assert_eq!((after.epoch, after.change, after.nodes.len()), (2, None, 4));

    let out = ctl(&coordinator, &["remove-node", &id]).await;
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    assert_eq!(text(&out.stdout), format!("remove-node {id}: finished\n"));
    let after = status(&cluster).await;
    assert_eq!((after.epoch, after.change, after.nodes.len()), (3, None, 3));
}

#[tokio::test]
async fn a_refused_change_exits_1_with_the_reason_d12d() {
    let cluster = Cluster::start(2, 0).await;
    let coordinator = cluster.coordinator.to_string();
    let member = cluster.nodes[0].id();
    let cases = [
        (
            "add-node",
            member.clone(),
            format!("already a member: {member}"),
        ),
        (
            "remove-node",
            "127.0.0.1:2".to_owned(),
            "not a member: 127.0.0.1:2".to_owned(),
        ),
        (
            "add-node",
            "nope".to_owned(),
            "not a valid host:port: nope".to_owned(),
        ),
    ];
    for (op, addr, reason) in cases {
        let out = ctl(&coordinator, &[op, &addr]).await;
        assert_eq!(out.status.code(), Some(1), "{out:?}");
        assert!(out.stdout.is_empty(), "{out:?}");
        assert_eq!(
            text(&out.stderr),
            format!("cluster-ctl: {op} {addr}: {reason}\n")
        );
    }
    assert_eq!(status(&cluster).await.epoch, 1);
}

#[tokio::test]
async fn a_second_change_while_one_runs_exits_1_at_once_d12b() {
    let cluster = Cluster::start(2, 0).await;
    let coordinator = cluster.coordinator.to_string();
    // Some keys to copy, written on their owners (no router here).
    for i in 0..50 {
        let key = format!("k{i}");
        let node = &cluster.nodes[cluster.owner(&key)];
        let mut c = within(Client::connect(node.addr)).await.unwrap();
        assert_eq!(ask(&mut c, &["SET", &key, "v"]).await, ok());
    }
    let new = start_node().await;
    let id = new.id();
    new.proxy.hold_command(Requests, "mrc.import");
    let first = {
        let (coordinator, id) = (coordinator.clone(), id.clone());
        tokio::spawn(async move { ctl(&coordinator, &["add-node", &id]).await })
    };
    within(async {
        while !status(&cluster)
            .await
            .change
            .is_some_and(|c| c.phase == Phase::Copying)
        {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await;

    let other = start_node().await;
    let out = ctl(&coordinator, &["add-node", &other.id()]).await;
    assert_eq!(out.status.code(), Some(1), "{out:?}");
    assert_eq!(
        text(&out.stderr),
        format!(
            "cluster-ctl: add-node {}: change in progress: add-node {id}\n",
            other.id()
        )
    );
    assert!(!first.is_finished(), "add-node returned before finishing");

    new.proxy.release(Requests);
    let out = within(first).await.unwrap();
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    assert_eq!(status(&cluster).await.epoch, 2);
}

#[tokio::test]
async fn without_a_coordinator_it_exits_1() {
    for op in ["add-node", "remove-node"] {
        let out = ctl(REFUSING, &[op, "127.0.0.1:7001"]).await;
        assert_eq!(out.status.code(), Some(1), "{out:?}");
        let err = text(&out.stderr);
        assert!(err.contains(REFUSING), "{err}");
    }
}

#[tokio::test]
async fn a_bad_or_missing_reply_exits_1() {
    for raw in [&b"+QUEUED\r\n"[..], b":1\r\n", b"nonsense\r\n", b""] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let serve = async {
            let (mut conn, _) = listener.accept().await.unwrap();
            let request = b"*2\r\n$11\r\nMRC.ADDNODE\r\n$14\r\n127.0.0.1:7001\r\n";
            let mut got = vec![0; request.len()];
            conn.read_exact(&mut got).await.unwrap();
            assert_eq!(got, request);
            conn.write_all(raw).await.unwrap();
        };
        let (out, ()) = tokio::join!(ctl(&addr, &["add-node", "127.0.0.1:7001"]), serve);
        assert_eq!(out.status.code(), Some(1), "{raw:?}");
        assert!(out.stdout.is_empty() && !out.stderr.is_empty(), "{out:?}");
    }
}

#[tokio::test]
async fn usage_errors_exit_2() {
    for args in [
        &["add-node"][..],
        &["remove-node"],
        &["add-node", "127.0.0.1:7001", "127.0.0.1:7002"],
        &["move-node", "127.0.0.1:7001"],
    ] {
        let out = ctl(REFUSING, args).await;
        assert_eq!(out.status.code(), Some(2), "{args:?}: {out:?}");
    }
}
