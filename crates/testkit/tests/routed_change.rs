//! Clients through real routers while the real coordinator moves keys (M3
//! step 23): a refused command catches up and is retried, invisibly to the
//! client, and a push is applied exactly once (D11, S15).
// Allowed in test files only (Mini 2 D3h).
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::time::Duration;

use mrc_common::client::Client;
use mrc_common::resp::Frame;
use mrc_testkit::cluster::{Cluster, start_node};
use mrc_testkit::proxy::Direction::Requests;
use mrc_testkit::{ask, bulk, ok, within};
use tokio::time::{sleep, timeout};

const KEYS: usize = 300;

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

    // One push per key, each on its own connection; the ones on moving keys
    // are parked on their source until the release.
    let pushes: Vec<_> = (0..60)
        .map(|i| {
            let router = cluster.routers[0];
            tokio::spawn(async move {
                let mut c = Client::connect(router).await.unwrap();
                let key = format!("l{i}");
                c.command(vec!["RPUSH".to_owned(), key, format!("x{i}")])
                    .await
                    .unwrap()
            })
        })
        .collect();
    sleep(Duration::from_millis(300)).await;
    // Keys that are not moving were not held up (I4).
    let done = pushes.iter().filter(|p| p.is_finished()).count();
    assert!(done > 0 && done < pushes.len(), "{done} finished");

    new.proxy.release(Requests);
    for push in pushes {
        let reply = timeout(Duration::from_secs(30), push)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(reply, Frame::Integer(1));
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
