//! Clients through real routers while the real coordinator moves keys (M3
//! step 23): a refused command catches up and is retried, invisibly to the
//! client, and a push is applied exactly once (D11, S15).
// Allowed in test files only (Mini 2 D3h).
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::time::Duration;

use mrc_common::client::Client;
use mrc_common::resp::Frame;
use mrc_common::ring::Ring;
use mrc_testkit::cluster::{Cluster, start_node};
use mrc_testkit::proxy::Direction::Requests;
use mrc_testkit::{ask, bulk, ok, within};
use tokio::time::timeout;

const KEYS: usize = 300;

/// mrc-check's per-command limit (S16): generous, never a timing check.
const OP_LIMIT: Duration = Duration::from_secs(30);

async fn change(cluster: &Cluster, command: &str, addr: &str) -> Frame {
    let mut c = within(Client::connect(cluster.coordinator)).await.unwrap();
    ask(&mut c, &[command, addr]).await
}

/// Every key, read through router `router`, holds `v<i>`.
async fn check_strings(cluster: &Cluster, router: usize) {
    let mut c = cluster.client(router).await;
    for i in 0..KEYS {
        let key = format!("s{i}");
        assert_eq!(
            ask(&mut c, &["GET", &key]).await,
            bulk(&format!("v{i}")),
            "{key}"
        );
    }
}

#[tokio::test]
async fn routers_follow_every_key_through_add_and_remove() {
    let cluster = Cluster::start(3, 2).await;
    let mut c = cluster.client(0).await;
    for i in 0..KEYS {
        let (key, value) = (format!("s{i}"), format!("v{i}"));
        assert_eq!(ask(&mut c, &["SET", &key, &value]).await, ok());
    }
    let new = start_node().await;
    assert_eq!(change(&cluster, "MRC.ADDNODE", &new.id()).await, ok());
    // Router 1 has seen nothing yet: it catches up on its first refusal.
    check_strings(&cluster, 1).await;
    check_strings(&cluster, 0).await;
    // EXISTS over keys on every node, counted once each, repeats included.
    let keys: Vec<String> = (0..20).map(|i| format!("s{i}")).collect();
    let mut exists = vec!["EXISTS"];
    exists.extend(keys.iter().map(String::as_str));
    exists.push("s0");
    exists.push("nope");
    assert_eq!(ask(&mut c, &exists).await, Frame::Integer(21));

    assert_eq!(change(&cluster, "MRC.REMOVENODE", &new.id()).await, ok());
    check_strings(&cluster, 0).await;
    check_strings(&cluster, 1).await;
    let mut c = cluster.client(1).await;
    assert_eq!(ask(&mut c, &exists).await, Frame::Integer(21));
}

#[tokio::test]
async fn pushes_during_a_change_are_applied_exactly_once_s15() {
    let cluster = Cluster::start(3, 1).await;
    // Some keys, so that the change has something to copy.
    let mut c = cluster.client(0).await;
    for i in 0..KEYS {
        let (key, value) = (format!("s{i}"), format!("v{i}"));
        assert_eq!(ask(&mut c, &["SET", &key, &value]).await, ok());
    }
    let new = start_node().await;
    // Held, so the change stays frozen in Copying while the pushes come.
    new.proxy.hold_command(Requests, "mrc.import");
    let adding = {
        let (coordinator, id) = (cluster.coordinator, new.id());
        tokio::spawn(async move {
            let mut c = Client::connect(coordinator).await.unwrap();
            c.command(vec!["MRC.ADDNODE".to_owned(), id]).await.unwrap()
        })
    };
    new.proxy.wait_held(Requests).await;
    // The keys that move to the new node (100 virtual nodes, as in Cluster).
    let mut grown: Vec<String> = cluster.nodes.iter().map(|n| n.id()).collect();
    grown.push(new.id());
    let next = Ring::new(grown.iter().map(String::as_str), 100);
    let moves = |key: &str| **next.owner(key.as_bytes()).unwrap() == *new.id();

    // One push per key, each on its own connection.
    let (moving, staying): (Vec<_>, Vec<_>) = (0..60)
        .map(|i| {
            let (router, key) = (cluster.routers[0], format!("l{i}"));
            let push = {
                let key = key.clone();
                tokio::spawn(async move {
                    let mut c = Client::connect(router).await.unwrap();
                    c.command(vec!["RPUSH".to_owned(), key, format!("x{i}")])
                        .await
                        .unwrap()
                })
            };
            (key, push)
        })
        .partition(|(key, _)| moves(key));
    assert!(!moving.is_empty() && !staying.is_empty());
    // Keys that are not moving are answered while the change is stuck in
    // Copying (I4)...
    for (key, push) in staying {
        let reply = timeout(OP_LIMIT, push).await.unwrap().unwrap();
        assert_eq!(reply, Frame::Integer(1), "{key}");
    }
    // ...and moving keys cannot be: they stay parked until step 6, which
    // cannot come while the IMPORT is held (D10b). No timing involved.
    for (key, push) in &moving {
        assert!(!push.is_finished(), "{key} was answered while frozen");
    }

    new.proxy.release(Requests);
    for (key, push) in moving {
        let reply = timeout(OP_LIMIT, push).await.unwrap().unwrap();
        assert_eq!(reply, Frame::Integer(1), "{key}");
    }
    assert_eq!(within(adding).await.unwrap(), ok());
    let mut c = cluster.client(0).await;
    for i in 0..60 {
        let key = format!("l{i}");
        assert_eq!(
            ask(&mut c, &["LRANGE", &key, "0", "-1"]).await,
            Frame::Array(vec![bulk(&format!("x{i}"))]),
            "{key}"
        );
    }
}

#[tokio::test]
async fn a_stale_router_retries_safely_past_a_stopped_removed_node_q12() {
    let cluster = Cluster::start(3, 1).await;
    let gone = 0;
    // One list per key, through the router, which keeps a connection to
    // every node in its pools.
    let mut c = cluster.client(0).await;
    let keys: Vec<String> = (0..KEYS).map(|i| format!("l{i}")).collect();
    for key in &keys {
        assert_eq!(ask(&mut c, &["RPUSH", key, "a"]).await, Frame::Integer(1));
    }
    // Removed behind the router's back, then stopped: the router's view
    // still sends its keys there, on connections that are now closed.
    let removed = cluster.nodes[gone].id();
    assert_eq!(change(&cluster, "MRC.REMOVENODE", &removed).await, ok());
    cluster.nodes[gone].proxy.stop();
    assert_eq!(epoch_of_router(&mut c).await, 1);

    // Every push, including those on the removed node's keys, lands exactly
    // once, with no error.
    for key in &keys {
        assert_eq!(
            ask(&mut c, &["RPUSH", key, "b"]).await,
            Frame::Integer(2),
            "{key}"
        );
    }
    for key in &keys {
        assert_eq!(
            ask(&mut c, &["LRANGE", key, "0", "-1"]).await,
            Frame::Array(vec![bulk("a"), bulk("b")]),
            "{key}"
        );
    }
    assert_eq!(epoch_of_router(&mut c).await, 2);
    assert!(keys.iter().any(|key| cluster.owner(key) == gone));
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
