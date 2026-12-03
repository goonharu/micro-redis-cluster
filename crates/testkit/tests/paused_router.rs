//! A router paused through membership changes while another serves (M4).
//! The pause is modelled by holding the router's client side (M4-G3): its
//! clients' commands wait unread while the cluster changes. The real
//! SIGSTOP is mrc-check's job. A request the router had already sent when it
//! paused is modelled by holding it at the node's proxy.
// Allowed in test files only (Mini 2 D3h).
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::time::Duration;

use mrc_common::client::Client;
use mrc_common::resp::Frame;
use mrc_common::ring::Ring;
use mrc_testkit::cluster::{Cluster, Node, start_node};
use mrc_testkit::proxy::Direction::Requests;
use mrc_testkit::workload::Workload;
use mrc_testkit::{ask, bulk, ok, within};
use tokio::task::JoinHandle;
use tokio::time::sleep;

/// Virtual nodes per member, as in testkit's `Cluster`.
const VNODES: u32 = 100;

/// Let the workload run for a while. Not a correctness wait (D7e): only how
/// much load each step meets.
async fn some_load() {
    sleep(Duration::from_millis(200)).await;
}

fn ring(ids: &[String]) -> Ring {
    Ring::new(ids.iter().map(String::as_str), VNODES)
}

/// The rings of these tests: as started, after adding `new`, then after
/// removing node 0.
fn three_rings(cluster: &Cluster, new: &Node) -> [Ring; 3] {
    let first: Vec<String> = cluster.nodes.iter().map(Node::id).collect();
    let mut grown = first.clone();
    grown.push(new.id());
    let shrunk = grown[1..].to_vec();
    [ring(&first), ring(&grown), ring(&shrunk)]
}

/// The owner of `key` in each ring.
fn owners<'a>(rings: &'a [Ring; 3], key: &str) -> [&'a str; 3] {
    rings
        .each_ref()
        .map(|r| &**r.owner(key.as_bytes()).unwrap())
}

/// The first key `l<i>` whose owners in the three rings pass `want`.
fn list_key(rings: &[Ring; 3], want: impl Fn([&str; 3]) -> bool) -> String {
    (0..)
        .map(|i| format!("l{i}"))
        .find(|key| want(owners(rings, key)))
        .unwrap()
}

/// Send `RPUSH key b` through router number `router` on a connection of its
/// own, and return the task waiting for the reply.
fn push_b(cluster: &Cluster, router: usize, key: &str) -> JoinHandle<Frame> {
    let (router, key) = (cluster.routers[router], key.to_owned());
    tokio::spawn(async move {
        let mut c = Client::connect(router).await.unwrap();
        c.command(vec!["RPUSH".to_owned(), key, "b".to_owned()])
            .await
            .unwrap()
    })
}

/// `key` holds `[a, b]` through every router, and router 1 caught up.
async fn pushed_once(cluster: &Cluster, key: &str) {
    let both = Frame::Array(vec![bulk("a"), bulk("b")]);
    for router in 0..2 {
        let mut c = cluster.client(router).await;
        let got = ask(&mut c, &["LRANGE", key, "0", "-1"]).await;
        assert_eq!(got, both, "{key} via router {router}");
    }
    let mut c = cluster.client(1).await;
    assert_eq!(epoch_of_router(&mut c).await, 3);
}

/// The router's epoch, from its `MRC.INFO`.
async fn epoch_of_router(c: &mut Client) -> i64 {
    let Frame::Bulk(text) = ask(c, &["MRC.INFO"]).await else {
        panic!("no MRC.INFO");
    };
    let text = String::from_utf8(text.to_vec()).unwrap();
    text.lines()
        .find_map(|line| line.strip_prefix("epoch:"))
        .unwrap()
        .trim()
        .parse()
        .unwrap()
}

/// Push `r<round>` onto every key; each list then holds `round` items.
async fn push_round(c: &mut Client, keys: &[String], round: i64) {
    for key in keys {
        let value = format!("r{round}");
        assert_eq!(
            ask(c, &["RPUSH", key, &value]).await,
            Frame::Integer(round),
            "{key}"
        );
    }
}

#[tokio::test]
async fn a_router_held_through_two_changes_catches_up_while_the_other_serves() {
    let mut cluster = Cluster::start(3, 2).await;
    // Clients 0, 2, 4 on router 0; 1, 3, 5 on router 1.
    let workload = Workload::start(&cluster.routers, 6);
    some_load().await;
    // Router 1 is at epoch 1, and certainly holds a pooled connection to
    // node 0 (nodes never close idle ones): the one it will find closed
    // after node 0 is removed and stopped (Q12).
    let mut probe = cluster.client(1).await;
    assert_eq!(epoch_of_router(&mut probe).await, 1);
    let on_node_0 = cluster.keys_on(0).next().unwrap();
    assert_eq!(ask(&mut probe, &["SET", &on_node_0, "warm"]).await, ok());

    // Keys whose owner is the same in all three rings: add a node, then
    // remove node 0.
    let new = start_node().await;
    let rings = three_rings(&cluster, &new);
    let steady: Vec<String> = (0..)
        .map(|i| format!("steady{i}"))
        .filter(|key| {
            let [a, b, c] = owners(&rings, key);
            a == b && b == c
        })
        .take(20)
        .collect();
    let mut steady_client = cluster.client(0).await;

    // Pause router 1, with at least one client command in hand.
    cluster.router_proxies[1].hold(Requests);
    cluster.router_proxies[1].wait_held(Requests).await;

    // Router 0 keeps serving keys that don't move, through both changes.
    push_round(&mut steady_client, &steady, 1).await;
    cluster.add(new).await;
    push_round(&mut steady_client, &steady, 2).await;
    let removed = cluster.remove_node(0).await;
    // As mrc-check's --stop-node: router 1's pooled connections to it close.
    removed.proxy.stop();
    push_round(&mut steady_client, &steady, 3).await;

    // Router 1 wakes two changes behind, with commands in hand.
    cluster.router_proxies[1].release(Requests);
    some_load().await;
    let report = workload.finish().await;
    // Every acknowledged write is there, through both routers, and no push
    // was applied twice; no client saw an error.
    report.assert_clean();
    assert!(report.ops > 100, "{} ops", report.ops);

    let mut c = cluster.client(1).await;
    assert_eq!(epoch_of_router(&mut c).await, 3);
    let rounds = Frame::Array(vec![bulk("r1"), bulk("r2"), bulk("r3")]);
    for router in 0..2 {
        let mut c = cluster.client(router).await;
        // Moved off node 0 by the remove, and still there.
        assert_eq!(ask(&mut c, &["GET", &on_node_0]).await, bulk("warm"));
        for key in &steady {
            let got = ask(&mut c, &["LRANGE", key, "0", "-1"]).await;
            assert_eq!(got, rounds, "{key} via router {router}");
        }
    }
}

#[tokio::test]
async fn a_push_held_at_a_node_removed_and_stopped_is_applied_once_q12() {
    // Router 1 sent the push to node 0 before its pause; node 0 is then
    // removed and stopped with the push unread. The router sees the
    // connection break after sending, two changes behind: a ring fetched
    // after the failure no longer lists node 0, so the retry is safe (Q12,
    // R11), and it lands once on the key's owner under ring 3.
    let mut cluster = Cluster::start(3, 2).await;
    let new = start_node().await;
    let rings = three_rings(&cluster, &new);
    let gone = cluster.nodes[0].id();
    // On node 0 until it is removed: the add leaves it there.
    let key = list_key(&rings, |[a, b, _]| a == gone && b == gone);
    // Written past the routers, so router 1 has no connection to node 0
    // yet: its first one will begin with the held push.
    let mut c = cluster.node_client(0).await;
    assert_eq!(ask(&mut c, &["RPUSH", &key, "a"]).await, Frame::Integer(1));

    cluster.nodes[0].proxy.hold_command(Requests, "rpush");
    let push = push_b(&cluster, 1, &key);
    cluster.nodes[0].proxy.wait_held(Requests).await;
    cluster.add(new).await;
    let removed = cluster.remove_node(0).await;
    assert!(!push.is_finished());
    // As mrc-check's --stop-node. The held push is never delivered.
    removed.proxy.stop();

    assert_eq!(within(push).await.unwrap(), Frame::Integer(2));
    pushed_once(&cluster, &key).await;
}

#[tokio::test]
async fn a_push_held_at_a_source_across_two_changes_is_applied_once() {
    // Router 1 sent the push to node 1 before its pause. The key moves from
    // node 1 to the new node in the first change, and node 0 is removed in
    // the second. Node 1 gets the push at epoch 3, refuses it, and router 1
    // (still at epoch 1) catches up and retries on the new node, once.
    let mut cluster = Cluster::start(3, 2).await;
    let new = start_node().await;
    let rings = three_rings(&cluster, &new);
    let (source, target) = (cluster.nodes[1].id(), new.id());
    let key = list_key(&rings, |[a, b, c]| {
        a == source && b == target && c == target
    });
    let mut c = cluster.node_client(1).await;
    assert_eq!(ask(&mut c, &["RPUSH", &key, "a"]).await, Frame::Integer(1));

    cluster.nodes[1].proxy.hold_command(Requests, "rpush");
    let push = push_b(&cluster, 1, &key);
    cluster.nodes[1].proxy.wait_held(Requests).await;
    cluster.add(new).await;
    cluster.remove_node(0).await;
    assert!(!push.is_finished());

    // Node 0 is gone, so node 1 is now number 0.
    let at_source = cluster.nodes.iter().find(|n| n.id() == source).unwrap();
    at_source.proxy.release(Requests);
    assert_eq!(within(push).await.unwrap(), Frame::Integer(2));
    pushed_once(&cluster, &key).await;
    // Only the new node has it; node 1 refuses to say (D9).
    let mut on_source = Client::connect(at_source.addr).await.unwrap();
    assert_eq!(
        ask(&mut on_source, &["EXISTS", &key]).await,
        Frame::Error("MRCMOVED 3".into())
    );
}
