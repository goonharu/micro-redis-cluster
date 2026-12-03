//! A node's part in a membership change, over real TCP (MIGRATION.md
//! section 4): PREPARE freezes a source, a frozen key's request is parked,
//! and SETRING E+1 answers it `-MRCMOVED <E+1>`.
// Allowed in test files only (Mini 2 D3h).
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use std::time::Duration;

use common::{Client, OK, encode, expect, start_bare};
use mrc_common::migration;
use mrc_common::ring::Ring;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::time::timeout;

/// Two other members; nothing listens on them, and nothing needs to.
const B: &str = "127.0.0.1:2";
const C: &str = "127.0.0.1:3";

fn strs(args: &[String]) -> Vec<&str> {
    args.iter().map(String::as_str).collect()
}

#[tokio::test]
async fn a_parked_request_is_answered_when_the_source_installs_the_next_ring_d10b() {
    let addr = start_bare().await;
    let a = addr.to_string();
    let (old, new) = (
        Ring::new([a.as_str(), B], 100),
        Ring::new([a.as_str(), B, C], 100),
    );
    let pick = |prefix: &str, moving: bool| {
        (0..)
            .map(|i| format!("{prefix}{i}"))
            .find(|key| {
                let key = key.as_bytes();
                migration::owns(&old, &a, key)
                    && migration::is_frozen(&old, &new, &a, key) == moving
            })
            .unwrap()
    };
    let (gone, stay) = (pick("m", true), pick("s", false));
    // A ring push's arguments: the members sorted, as on the wire.
    let push = |command: &'static str, epoch: &'static str, members: &[&str]| {
        let mut members: Vec<String> = members.iter().map(|m| (*m).to_owned()).collect();
        members.sort();
        let mut args = vec![
            command.to_owned(),
            a.clone(),
            epoch.to_owned(),
            "100".to_owned(),
        ];
        args.extend(members);
        args
    };
    let prepare = push("MRC.PREPARE", "2", &[&a, B, C]);
    let next = push("MRC.SETRING", "2", &[&a, B, C]);

    let mut coordinator = Client::connect(addr).await;
    coordinator
        .cmd(&strs(&push("MRC.SETRING", "1", &[&a, B])), ":1\r\n")
        .await;
    let mut client = Client::connect(addr).await;
    client.cmd(&["SET", &gone, "v"], OK).await;
    client.cmd(&["SET", &stay, "v"], OK).await;
    coordinator.cmd(&strs(&prepare), ":1\r\n").await;

    // The moving key's push is parked: no reply yet.
    let mut parked = Client::connect(addr).await;
    parked
        .0
        .write_all(&encode(&["RPUSH", &gone, "x"]))
        .await
        .unwrap();
    let mut byte = [0u8; 1];
    let early = timeout(Duration::from_millis(200), parked.0.read_exact(&mut byte)).await;
    assert!(early.is_err(), "a parked request was answered early");
    // Meanwhile the rest is served, and a repeated PREPARE changes nothing.
    client.cmd(&["GET", &stay], "$1\r\nv\r\n").await;
    coordinator.cmd(&strs(&prepare), ":1\r\n").await;

    coordinator.cmd(&strs(&next), ":2\r\n").await;
    expect(&mut parked.0, b"-MRCMOVED 2\r\n").await;
    // The connection goes on as usual (one request at a time).
    parked.cmd(&["GET", &stay], "$1\r\nv\r\n").await;
    // A late PREPARE is refused (R3).
    coordinator
        .cmd(
            &strs(&prepare),
            "-ERR mrc.prepare: epoch 2 is not above the node's epoch 2\r\n",
        )
        .await;
}

#[tokio::test]
async fn prepare_arguments_are_checked_like_setring() {
    let addr = start_bare().await;
    let mut c = Client::connect(addr).await;
    c.cmd(
        &["MRC.PREPARE", "127.0.0.1:1", "2"],
        "-ERR wrong number of arguments for 'mrc.prepare' command\r\n",
    )
    .await;
    c.cmd(
        &["MRC.PREPARE", "127.0.0.1:1", "x", "100", "127.0.0.1:1"],
        "-ERR mrc bad ring: epoch is not an integer\r\n",
    )
    .await;
}

#[tokio::test]
async fn export_answers_the_snapshot_in_chunks_over_the_wire() {
    let addr = start_bare().await;
    let a = addr.to_string();
    let (old, new) = (
        Ring::new([a.as_str(), B], 100),
        Ring::new([a.as_str(), B, C], 100),
    );
    let gone = (0..)
        .map(|i| format!("m{i}"))
        .find(|key| migration::is_frozen(&old, &new, &a, key.as_bytes()))
        .unwrap();
    let mut members = vec![a.clone(), B.to_owned()];
    members.sort();
    let mut setring = vec![
        "MRC.SETRING".to_owned(),
        a.clone(),
        "1".into(),
        "100".into(),
    ];
    setring.extend(members.iter().cloned());
    members.push(C.to_owned());
    members.sort();
    let mut prepare = vec![
        "MRC.PREPARE".to_owned(),
        a.clone(),
        "2".into(),
        "100".into(),
    ];
    prepare.extend(members);

    let mut c = Client::connect(addr).await;
    c.cmd(&strs(&setring), ":1\r\n").await;
    c.cmd(&["RPUSH", &gone, "a", "b"], ":2\r\n").await;
    c.cmd(
        &["MRC.EXPORT", "2", "0", "256"],
        "-ERR mrc.export: not frozen for epoch 2\r\n",
    )
    .await;
    c.cmd(&strs(&prepare), ":1\r\n").await;
    let entry = format!(
        "*3\r\n${}\r\n{gone}\r\n$4\r\nlist\r\n*2\r\n$1\r\na\r\n$1\r\nb\r\n",
        gone.len()
    );
    c.cmd(
        &["MRC.EXPORT", "2", "0", "256"],
        &format!("*2\r\n:0\r\n*1\r\n{entry}"),
    )
    .await;
    c.cmd(
        &["MRC.EXPORT", "2", "0", "0"],
        "-ERR mrc.export: count must be an integer from 1 to 1024\r\n",
    )
    .await;
}

#[tokio::test]
async fn import_stores_keys_a_target_serves_after_its_setring() {
    let addr = start_bare().await;
    let id = addr.to_string();
    let mut c = Client::connect(addr).await;
    c.cmd(
        &[
            "MRC.IMPORT",
            "2",
            "s",
            "string",
            "v",
            "l",
            "list",
            "2",
            "a",
            "b",
        ],
        ":2\r\n",
    )
    .await;
    c.cmd(&["GET", "s"], "-MRCMOVED 0\r\n").await;
    c.cmd(&["MRC.SETRING", &id, "2", "100", &id], ":2\r\n")
        .await;
    c.cmd(&["GET", "s"], "$1\r\nv\r\n").await;
    c.cmd(&["LRANGE", "l", "0", "-1"], "*2\r\n$1\r\na\r\n$1\r\nb\r\n")
        .await;
    // Late: refused (R3). Malformed: refused by the parser.
    c.cmd(
        &["MRC.IMPORT", "2", "s", "string", "stale"],
        "-ERR mrc.import: epoch 2 is not above the node's epoch 2\r\n",
    )
    .await;
    c.cmd(
        &["MRC.IMPORT", "3", "s", "string", "v", "s", "string", "w"],
        "-ERR mrc.import: a key appears twice\r\n",
    )
    .await;
    c.cmd(&["GET", "s"], "$1\r\nv\r\n").await;
}

#[tokio::test]
async fn the_release_is_acked_only_once_every_moved_key_is_gone_r2() {
    let addr = start_bare().await;
    let a = addr.to_string();
    let (old, new) = (
        Ring::new([a.as_str(), B], 100),
        Ring::new([a.as_str(), B, C], 100),
    );
    let mut members = vec![a.clone(), B.to_owned()];
    members.sort();
    let mut setring = vec![
        "MRC.SETRING".to_owned(),
        a.clone(),
        "1".into(),
        "100".into(),
    ];
    setring.extend(members.iter().cloned());
    members.push(C.to_owned());
    members.sort();
    let mut prepare = vec![
        "MRC.PREPARE".to_owned(),
        a.clone(),
        "2".into(),
        "100".into(),
    ];
    prepare.extend(members.iter().cloned());
    let mut release = vec![
        "MRC.SETRING".to_owned(),
        a.clone(),
        "2".into(),
        "100".into(),
    ];
    release.extend(members);

    let mut c = Client::connect(addr).await;
    c.cmd(&strs(&setring), ":1\r\n").await;
    // Enough moving keys for several drop steps, whatever port A got.
    let (mut moving, mut staying) = (0, 0);
    for i in 0.. {
        if moving == 600 {
            break;
        }
        let key = format!("k{i}");
        if !migration::owns(&old, &a, key.as_bytes()) {
            continue;
        }
        c.cmd(&["SET", &key, "v"], OK).await;
        if migration::is_frozen(&old, &new, &a, key.as_bytes()) {
            moving += 1;
        } else {
            staying += 1;
        }
    }
    c.cmd(&strs(&prepare), &format!(":{moving}\r\n")).await;
    c.cmd(&strs(&release), ":2\r\n").await;
    // Acked: the drop is complete, not merely started.
    let mut other = Client::connect(addr).await;
    let text = mrc_common::client::Client::connect(addr)
        .await
        .unwrap()
        .command(vec!["MRC.INFO"])
        .await
        .unwrap();
    let keys = mrc_common::info::NodeInfo::from_frame(&text).unwrap().keys;
    assert_eq!(keys, staying);
    // A repeat is acked the same, with nothing left to drop.
    other.cmd(&strs(&release), ":2\r\n").await;
}
