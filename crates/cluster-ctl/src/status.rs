//! `cluster-ctl status` (D6c, D12f).

use std::fmt::Write;
use std::time::Duration;

use mrc_common::client::Client;
use mrc_common::status::{Change, ClusterStatus, LastChange, Outcome};
use serde_json::{Value, json};
use tokio::time::timeout;

/// How long the coordinator may take. It waits about 1s for its slowest node.
const LIMIT: Duration = Duration::from_secs(5);

/// Ask the coordinator for the cluster's state.
pub async fn fetch(coordinator: &str) -> Result<ClusterStatus, String> {
    let fetch = async {
        let mut client = Client::connect(coordinator)
            .await
            .map_err(|err| format!("cannot connect: {err}"))?;
        let reply = client
            .command(["MRC.STATUS"])
            .await
            .map_err(|err| format!("connection failed: {err}"))?;
        ClusterStatus::from_frame(&reply).map_err(|err| format!("bad reply to MRC.STATUS: {err}"))
    };
    match timeout(LIMIT, fetch).await {
        Ok(result) => result,
        Err(_) => Err(format!("no reply within {}s", LIMIT.as_secs())),
    }
}

/// The table people read: the epoch, the change in progress (D12f), how the
/// last one ended, then every member. A node that did not answer shows `?`.
pub fn table(status: &ClusterStatus) -> String {
    let width = status
        .nodes
        .iter()
        .map(|node| node.addr.chars().count())
        .max()
        .unwrap_or(0)
        .max("NODE".len());
    let mut text = format!("epoch:  {}\n", status.epoch);
    match &status.change {
        Some(change) => text.push_str(&change_lines(change)),
        None => text.push_str("change: none\n"),
    }
    match &status.last {
        Some(last) => text.push_str(&last_line(last)),
        None => text.push_str("last:   none\n"),
    }
    text.push('\n');
    // Writing to a String cannot fail.
    let _ = writeln!(text, "{:width$}  {:>10}", "NODE", "KEYS");
    for node in &status.nodes {
        let keys = node.keys.map_or("?".to_owned(), |keys| keys.to_string());
        let _ = writeln!(text, "{:width$}  {keys:>10}", node.addr);
    }
    text
}

/// `change: add-node 127.0.0.1:7101 · Copying · 37/41 keys · 0.12s`, then
/// the sources and targets, and why it is stuck if it is (R4).
fn change_lines(change: &Change) -> String {
    let mut text = format!(
        "change: {} {} · {} · {}/{} keys · {}\n",
        change.op,
        change.addr,
        change.phase,
        change.copied,
        change.frozen,
        seconds(change.elapsed_ms)
    );
    let _ = writeln!(
        text,
        "        sources: {} · targets: {}",
        list(&change.sources),
        list(&change.targets)
    );
    if let Some(reason) = &change.stuck {
        let _ = writeln!(text, "        stuck: {reason}");
    }
    text
}

/// `last:   remove-node 127.0.0.1:7003 · finished · 1.52s`, or `refused:`
/// and the reason.
fn last_line(last: &LastChange) -> String {
    let outcome = match &last.outcome {
        Outcome::Finished => "finished".to_owned(),
        Outcome::Refused(reason) => format!("refused: {reason}"),
    };
    format!(
        "last:   {} {} · {outcome} · {}\n",
        last.op,
        last.addr,
        seconds(last.elapsed_ms)
    )
}

fn list(ids: &[mrc_common::ring::NodeId]) -> String {
    if ids.is_empty() {
        return "none".to_owned();
    }
    ids.iter().map(|id| &**id).collect::<Vec<_>>().join(", ")
}

/// Milliseconds as seconds with two decimals: `0.12s`.
fn seconds(ms: u64) -> String {
    format!("{}.{:02}s", ms / 1000, ms % 1000 / 10)
}

/// The same data as JSON; a node that did not answer has `null` keys.
pub fn json(status: &ClusterStatus) -> Value {
    let nodes: Vec<Value> = status
        .nodes
        .iter()
        .map(|node| json!({ "addr": &*node.addr, "keys": node.keys }))
        .collect();
    let change = status.change.as_ref().map(|change| {
        json!({
            "op": change.op.name(),
            "addr": &*change.addr,
            "phase": change.phase.name(),
            "stuck": change.stuck,
            "sources": change.sources.iter().map(|id| &**id).collect::<Vec<_>>(),
            "targets": change.targets.iter().map(|id| &**id).collect::<Vec<_>>(),
            "copied": change.copied,
            "frozen": change.frozen,
            "elapsed_ms": change.elapsed_ms,
        })
    });
    let last = status.last.as_ref().map(|last| {
        let (result, reason) = match &last.outcome {
            Outcome::Finished => ("finished", None),
            Outcome::Refused(reason) => ("refused", Some(reason.as_str())),
        };
        json!({
            "op": last.op.name(),
            "addr": &*last.addr,
            "result": result,
            "reason": reason,
            "elapsed_ms": last.elapsed_ms,
        })
    });
    json!({ "epoch": status.epoch, "nodes": nodes, "change": change, "last": last })
}

#[cfg(test)]
mod tests {
    use mrc_common::status::{NodeStatus, Op, Phase};

    use super::*;

    fn status() -> ClusterStatus {
        let node = |addr: &str, keys| NodeStatus {
            addr: addr.into(),
            keys,
        };
        ClusterStatus {
            epoch: 1,
            nodes: vec![
                node("127.0.0.1:7001", Some(34)),
                node("127.0.0.1:7002", None),
            ],
            change: None,
            last: None,
        }
    }

    fn busy() -> ClusterStatus {
        ClusterStatus {
            change: Some(Change {
                op: Op::AddNode,
                addr: "127.0.0.1:7101".into(),
                phase: Phase::Copying,
                stuck: None,
                sources: vec!["127.0.0.1:7001".into(), "127.0.0.1:7002".into()],
                targets: vec!["127.0.0.1:7101".into()],
                copied: 37,
                frozen: 41,
                elapsed_ms: 120,
            }),
            last: Some(LastChange {
                op: Op::RemoveNode,
                addr: "127.0.0.1:7003".into(),
                outcome: Outcome::Finished,
                elapsed_ms: 1520,
            }),
            ..status()
        }
    }

    #[test]
    fn the_table_lines_up_and_marks_silent_nodes() {
        assert_eq!(
            table(&status()),
            "epoch:  1\n\
             change: none\n\
             last:   none\n\
             \n\
             NODE                  KEYS\n\
             127.0.0.1:7001          34\n\
             127.0.0.1:7002           ?\n"
        );
    }

    #[test]
    fn json_has_the_same_data() {
        assert_eq!(
            json(&status()),
            json!({
                "epoch": 1,
                "nodes": [
                    { "addr": "127.0.0.1:7001", "keys": 34 },
                    { "addr": "127.0.0.1:7002", "keys": null },
                ],
                "change": null,
                "last": null,
            })
        );
    }

    #[test]
    fn the_table_shows_the_change_and_the_last_one_d12f() {
        assert_eq!(
            table(&busy()),
            "epoch:  1\n\
             change: add-node 127.0.0.1:7101 · Copying · 37/41 keys · 0.12s\n        \
             sources: 127.0.0.1:7001, 127.0.0.1:7002 · targets: 127.0.0.1:7101\n\
             last:   remove-node 127.0.0.1:7003 · finished · 1.52s\n\
             \n\
             NODE                  KEYS\n\
             127.0.0.1:7001          34\n\
             127.0.0.1:7002           ?\n"
        );
    }

    #[test]
    fn the_table_shows_why_a_change_is_stuck_or_was_refused_r4() {
        let mut status = busy();
        if let Some(change) = &mut status.change {
            change.stuck = Some("node 127.0.0.1:7001 replied ERR x".into());
            change.sources.clear();
            change.elapsed_ms = 61_005;
        }
        status.last = Some(LastChange {
            op: Op::AddNode,
            addr: "127.0.0.1:7001".into(),
            outcome: Outcome::Refused("127.0.0.1:7001 is already a member".into()),
            elapsed_ms: 3,
        });
        let text = table(&status);
        let head: Vec<&str> = text.lines().take(5).collect();
        assert_eq!(
            head,
            [
                "epoch:  1",
                "change: add-node 127.0.0.1:7101 · Copying · 37/41 keys · 61.00s",
                "        sources: none · targets: 127.0.0.1:7101",
                "        stuck: node 127.0.0.1:7001 replied ERR x",
                "last:   add-node 127.0.0.1:7001 · refused: 127.0.0.1:7001 is already a member · 0.00s",
            ]
        );
    }

    #[test]
    fn json_has_the_change_and_the_last_one() {
        let value = json(&busy());
        assert_eq!(
            value["change"],
            json!({
                "op": "add-node",
                "addr": "127.0.0.1:7101",
                "phase": "Copying",
                "stuck": null,
                "sources": ["127.0.0.1:7001", "127.0.0.1:7002"],
                "targets": ["127.0.0.1:7101"],
                "copied": 37,
                "frozen": 41,
                "elapsed_ms": 120,
            })
        );
        assert_eq!(
            value["last"],
            json!({
                "op": "remove-node",
                "addr": "127.0.0.1:7003",
                "result": "finished",
                "reason": null,
                "elapsed_ms": 1520,
            })
        );
    }
}
