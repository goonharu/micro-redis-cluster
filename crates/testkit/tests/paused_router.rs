//! A router paused through membership changes while another serves (M4).
//! The pause is modelled by holding the router's client side (M4-G3): its
//! clients' commands wait unread while the cluster changes. The real
//! SIGSTOP is mrc-check's job.
// Allowed in test files only (Mini 2 D3h).
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::time::Duration;

use mrc_common::client::Client;
use mrc_common::resp::Frame;
use mrc_common::ring::Ring;
use mrc_testkit::cluster::{Cluster, Node, start_node};
use mrc_testkit::proxy::Direction::Requests;
use mrc_testkit::workload::Workload;
use mrc_testkit::{ask, bulk, ok};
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
    let first: Vec<String> = cluster.nodes.iter().map(Node::id).collect();
    let mut grown = first.clone();
    grown.push(new.id());
    let shrunk = grown[1..].to_vec();
    let rings = [ring(&first), ring(&grown), ring(&shrunk)];
    let steady: Vec<String> = (0..)
        .map(|i| format!("steady{i}"))
        .filter(|key| {
            let owners: Vec<&str> = rings
                .iter()
                .map(|r| &**r.owner(key.as_bytes()).unwrap())
                .collect();
            owners.windows(2).all(|w| w[0] == w[1])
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
