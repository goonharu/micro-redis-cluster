//! A static cluster end to end, in this process (D7b): a coordinator, nodes
//! and two routers, driven through the routers.
// Allowed in test files only (Mini 2 D3h).
#![allow(clippy::unwrap_used, clippy::expect_used)]

use mrc_common::info::NodeInfo;
use mrc_common::resp::Frame;
use mrc_testkit::cluster::Cluster;
use mrc_testkit::proxy::Direction::{Replies, Requests};
use mrc_testkit::{ask, bulk, ok, within};

#[tokio::test]
async fn every_command_works_through_both_routers() {
    let cluster = Cluster::start(3, 2).await;
    for (write, read) in [(0, 1), (1, 0)] {
        let mut w = cluster.client(write).await;
        let mut r = cluster.client(read).await;
        assert_eq!(ask(&mut w, &["PING"]).await, Frame::Simple("PONG".into()));
        assert_eq!(ask(&mut w, &["SELECT", "0"]).await, ok());
        for i in 0..20 {
            let (s, l) = (format!("s{write}-{i}"), format!("l{write}-{i}"));
            assert_eq!(ask(&mut r, &["GET", &s]).await, Frame::NullBulk);
            assert_eq!(ask(&mut w, &["SET", &s, "v"]).await, ok());
            assert_eq!(ask(&mut r, &["GET", &s]).await, bulk("v"));
            assert_eq!(ask(&mut w, &["RPUSH", &l, "b"]).await, Frame::Integer(1));
            assert_eq!(ask(&mut r, &["LPUSH", &l, "a"]).await, Frame::Integer(2));
            assert_eq!(ask(&mut w, &["LLEN", &l]).await, Frame::Integer(2));
            assert_eq!(
                ask(&mut r, &["LRANGE", &l, "0", "-1"]).await,
                Frame::Array(vec![bulk("a"), bulk("b")])
            );
            assert_eq!(
                ask(&mut r, &["EXISTS", &s, &l, "nope", &s]).await,
                Frame::Integer(3)
            );
        }
    }
}

#[tokio::test]
async fn each_key_is_on_its_owner_only() {
    let cluster = Cluster::start(3, 2).await;
    let mut clients = [cluster.client(0).await, cluster.client(1).await];
    let mut nodes = Vec::new();
    for node in 0..3 {
        nodes.push(cluster.node_client(node).await);
    }
    let mut owned = [0; 3];
    for i in 0..100 {
        let key = format!("k{i}");
        assert_eq!(ask(&mut clients[i % 2], &["SET", &key, "v"]).await, ok());
        owned[cluster.owner(&key)] += 1;
        // The owner has it; every other node refuses to say (D9).
        for (node, client) in nodes.iter_mut().enumerate() {
            let expected = if node == cluster.owner(&key) {
                Frame::Integer(1)
            } else {
                Frame::Error("MRCMOVED 1".into())
            };
            let reply = ask(client, &["EXISTS", &key]).await;
            assert_eq!(reply, expected, "{key} on node {node}");
        }
    }
    assert!(owned.iter().all(|count| *count > 0), "{owned:?}");
    // And holds nothing else.
    for (node, client) in nodes.iter_mut().enumerate() {
        let info = NodeInfo::from_frame(&ask(client, &["MRC.INFO"]).await).unwrap();
        assert_eq!(info.keys, owned[node], "node {node}");
    }
}

#[tokio::test]
async fn a_held_reply_does_not_block_another_clients_key_q2() {
    let cluster = Cluster::start(3, 1).await;
    // Two keys on the same node, through the same router.
    let keys: Vec<String> = cluster.keys_on(0).take(2).collect();
    let proxy = &cluster.nodes[0].proxy;
    let mut one = cluster.client(0).await;
    let mut two = cluster.client(0).await;

    proxy.hold_next(Replies);
    let stalled = async { ask(&mut one, &["SET", &keys[0], "v"]).await };
    let other = async {
        proxy.wait_held(Replies).await;
        assert_eq!(ask(&mut two, &["SET", &keys[1], "w"]).await, ok());
        assert_eq!(ask(&mut two, &["GET", &keys[1]]).await, bulk("w"));
        proxy.release(Replies);
    };
    let (reply, ()) = within(async { tokio::join!(stalled, other) }).await;
    assert_eq!(reply, ok());
}

#[tokio::test]
async fn a_stuck_node_does_not_block_keys_on_other_nodes() {
    let cluster = Cluster::start(3, 1).await;
    let [stuck, free] = [0, 1].map(|node| cluster.keys_on(node).next().unwrap());
    let proxy = &cluster.nodes[0].proxy;
    let mut one = cluster.client(0).await;
    let mut two = cluster.client(0).await;

    proxy.hold(Requests);
    let stalled = async { ask(&mut one, &["RPUSH", &stuck, "a"]).await };
    let other = async {
        proxy.wait_held(Requests).await;
        for i in 1..=10 {
            assert_eq!(
                ask(&mut two, &["RPUSH", &free, "x"]).await,
                Frame::Integer(i)
            );
        }
        proxy.release(Requests);
    };
    let (reply, ()) = within(async { tokio::join!(stalled, other) }).await;
    // Late, but applied exactly once.
    assert_eq!(reply, Frame::Integer(1));
    assert_eq!(ask(&mut two, &["LLEN", &stuck]).await, Frame::Integer(1));
}

#[tokio::test]
async fn a_held_router_stalls_only_its_own_clients_m4_g3() {
    // Holding a router's client side models a paused router (M4-G3): its
    // client waits, the other router keeps serving, and the held push is
    // applied once on release.
    let cluster = Cluster::start(3, 2).await;
    let proxy = &cluster.router_proxies[1];
    let mut paused = cluster.client(1).await;
    let mut live = cluster.client(0).await;

    proxy.hold(Requests);
    let stalled = async { ask(&mut paused, &["RPUSH", "held", "a"]).await };
    let other = async {
        proxy.wait_held(Requests).await;
        assert_eq!(
            ask(&mut live, &["RPUSH", "held", "b"]).await,
            Frame::Integer(1)
        );
        // The held push has not reached its router.
        let only_b = Frame::Array(vec![bulk("b")]);
        assert_eq!(ask(&mut live, &["LRANGE", "held", "0", "-1"]).await, only_b);
        proxy.release(Requests);
    };
    let (reply, ()) = within(async { tokio::join!(stalled, other) }).await;
    assert_eq!(reply, Frame::Integer(2));
    let both = Frame::Array(vec![bulk("b"), bulk("a")]);
    for router in 0..2 {
        let mut c = cluster.client(router).await;
        assert_eq!(ask(&mut c, &["LRANGE", "held", "0", "-1"]).await, both);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_acknowledged_push_is_there_exactly_once() {
    const CLIENTS: usize = 16;
    const PUSHES: usize = 50;
    const LISTS: usize = 5;
    let cluster = Cluster::start(3, 2).await;
    let mut tasks = Vec::new();
    for c in 0..CLIENTS {
        let mut client = cluster.client(c % 2).await;
        tasks.push(tokio::spawn(async move {
            for i in 0..PUSHES {
                let (list, value) = (format!("l{}", i % LISTS), format!("c{c}-{i}"));
                let reply = ask(&mut client, &["RPUSH", &list, &value]).await;
                assert!(matches!(reply, Frame::Integer(_)), "{reply:?}");
            }
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }
    for router in 0..2 {
        let mut client = cluster.client(router).await;
        let mut seen = Vec::new();
        for list in 0..LISTS {
            let list = format!("l{list}");
            match ask(&mut client, &["LRANGE", &list, "0", "-1"]).await {
                Frame::Array(items) => seen.extend(items),
                other => panic!("{other:?}"),
            }
        }
        assert_eq!(seen.len(), CLIENTS * PUSHES);
        for c in 0..CLIENTS {
            for i in 0..PUSHES {
                let value = bulk(&format!("c{c}-{i}"));
                assert!(seen.contains(&value), "{value:?} is missing");
            }
        }
    }
}

#[tokio::test]
async fn every_node_has_the_first_ring_once_routers_serve_d8() {
    // Cluster::start returns once its routers have fetched the ring, which
    // the coordinator publishes only after every node installed it.
    let cluster = Cluster::start(3, 1).await;
    for (i, node) in cluster.nodes.iter().enumerate() {
        let mut c = cluster.node_client(i).await;
        let info = NodeInfo::from_frame(&ask(&mut c, &["MRC.INFO"]).await).unwrap();
        assert_eq!(info.epoch, 1);
        assert_eq!(info.id.as_deref(), Some(node.id().as_str()));
    }
}
