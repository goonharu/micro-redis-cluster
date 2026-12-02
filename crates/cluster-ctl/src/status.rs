//! `cluster-ctl status` (D6c).

use std::fmt::Write;
use std::time::Duration;

use mrc_common::client::Client;
use mrc_common::status::ClusterStatus;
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

/// The table people read. A node that did not answer shows `?`.
pub fn table(status: &ClusterStatus) -> String {
    let width = status
        .nodes
        .iter()
        .map(|node| node.addr.chars().count())
        .max()
        .unwrap_or(0)
        .max("NODE".len());
    // TODO(D12): show the progress of a membership change.
    let mut text = format!("epoch:  {}\nchange: none\n\n", status.epoch);
    // Writing to a String cannot fail.
    let _ = writeln!(text, "{:width$}  {:>10}", "NODE", "KEYS");
    for node in &status.nodes {
        let keys = node.keys.map_or("?".to_owned(), |keys| keys.to_string());
        let _ = writeln!(text, "{:width$}  {keys:>10}", node.addr);
    }
    text
}

/// The same data as JSON; a node that did not answer has `null` keys.
pub fn json(status: &ClusterStatus) -> Value {
    let nodes: Vec<Value> = status
        .nodes
        .iter()
        .map(|node| json!({ "addr": &*node.addr, "keys": node.keys }))
        .collect();
    // TODO(D12): the progress of a membership change.
    json!({ "epoch": status.epoch, "nodes": nodes, "change": null })
}

#[cfg(test)]
mod tests {
    use mrc_common::status::NodeStatus;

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
        }
    }

    #[test]
    fn the_table_lines_up_and_marks_silent_nodes() {
        assert_eq!(
            table(&status()),
            "epoch:  1\n\
             change: none\n\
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
            })
        );
    }
}
