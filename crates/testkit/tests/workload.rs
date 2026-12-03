//! The checked workload through real routers while the cluster changes (M3
//! step 25): no client-visible error, no lost write, no push applied twice
//! (D7d, S15).
// Allowed in test files only (Mini 2 D3h).
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::time::Duration;

use mrc_common::client::Client;
use mrc_common::resp::Frame;
use mrc_testkit::cluster::{Cluster, start_node};
use mrc_testkit::proxy::Direction::Requests;
use mrc_testkit::workload::Workload;
use mrc_testkit::{ask, ok, within};
use tokio::time::sleep;

/// Let the workload run for a while between changes. Not a correctness
/// wait (D7e): only how much load each change meets.
async fn some_load() {
    sleep(Duration::from_millis(200)).await;
}

#[tokio::test]
async fn the_checker_catches_a_lost_and_a_doubled_write() {
    let cluster = Cluster::start(3, 1).await;
    let workload = Workload::start(&cluster.routers, 1);
    some_load().await;
    let stopped = workload.stop().await;
    // Behind the clients' backs: a SET they never sent, and a push twice.
    for (key, command) in [
        ("w0s0", ["SET", "w0s0", "bogus"]),
        ("w0l0", ["RPUSH", "w0l0", "x"]),
    ] {
        let mut c = cluster.node_client(cluster.owner(key)).await;
        ask(&mut c, &command).await;
    }
    let report = stopped.check().await;
    assert!(report.ops > 0);
    let failures = report.failures.join("\n");
    assert!(failures.contains("final GET w0s0"), "{failures}");
    assert!(failures.contains("final LRANGE w0l0"), "{failures}");
}

#[tokio::test]
async fn a_workload_through_adds_and_removes_is_clean() {
    let mut cluster = Cluster::start(3, 2).await;
    let workload = Workload::start(&cluster.routers, 6);
    some_load().await;
    let added = cluster.add_node().await;
    let added = cluster.nodes[added].id();
    some_load().await;
    // One of the first nodes: its keys move to every other node.
    cluster.remove_node(0).await;
    some_load().await;
    let again = cluster.add_node().await;
    some_load().await;
    cluster.remove_node(again).await;
    some_load().await;
    let report = workload.finish().await;
    report.assert_clean();
    assert!(report.ops > 100, "{} ops", report.ops);
    // Three nodes: the two first ones left, and the first one added.
    let ids: Vec<String> = cluster.nodes.iter().map(|n| n.id()).collect();
    assert_eq!(ids.len(), 3);
    assert!(ids.contains(&added));
}

#[tokio::test]
async fn a_router_stalled_through_a_whole_change_catches_up_7a() {
    // Its push is held on the way to the key's owner while the key moves
    // away and the change finishes; then it arrives late.
    let mut cluster = Cluster::start(3, 1).await;
    let new = start_node().await;
    let mut grown: Vec<String> = cluster.nodes.iter().map(|n| n.id()).collect();
    grown.push(new.id());
    let next = mrc_common::ring::Ring::new(grown.iter().map(String::as_str), 100);
    let key = (0..)
        .map(|i| format!("m{i}"))
        .find(|key| **next.owner(key.as_bytes()).unwrap() == *new.id())
        .unwrap();
    let source = cluster.owner(&key);
    // Written past the router, so the router has no connection to the
    // source yet: its first one will begin with the held push.
    let mut c = cluster.node_client(source).await;
    assert_eq!(ask(&mut c, &["RPUSH", &key, "a"]).await, Frame::Integer(1));

    cluster.nodes[source].proxy.hold_command(Requests, "rpush");
    let push = {
        let router = cluster.routers[0];
        let key = key.clone();
        tokio::spawn(async move {
            let mut c = Client::connect(router).await.unwrap();
            c.command(vec!["RPUSH".to_owned(), key, "b".to_owned()])
                .await
                .unwrap()
        })
    };
    cluster.nodes[source].proxy.wait_held(Requests).await;
    let added = cluster.add(new).await;
    assert!(!push.is_finished());

    cluster.nodes[source].proxy.release(Requests);
    assert_eq!(within(push).await.unwrap(), Frame::Integer(2));
    let mut c = cluster.client(0).await;
    let both = Frame::Array(vec![mrc_testkit::bulk("a"), mrc_testkit::bulk("b")]);
    assert_eq!(ask(&mut c, &["LRANGE", &key, "0", "-1"]).await, both);
    // On the new node, once.
    let mut on_new = cluster.node_client(added).await;
    assert_eq!(ask(&mut on_new, &["LRANGE", &key, "0", "-1"]).await, both);
    assert_eq!(ask(&mut c, &["SET", "after", "x"]).await, ok());
}
