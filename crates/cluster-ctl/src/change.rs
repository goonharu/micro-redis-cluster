//! `cluster-ctl add-node` / `remove-node` (D12b, D12c; MIGRATION.md section
//! 10): ask the coordinator for the change and wait for its answer, which
//! comes only once the change has finished, or at once if it is refused.
//! There is no timeout here: a change is never abandoned halfway (D12e), and
//! mrc-check's `--ctl-timeout` is the outer bound.

use mrc_common::client::Client;
use mrc_common::resp::Frame;
use mrc_common::status::Op;

/// Run `op` on `addr` through the coordinator at `coordinator`. `Err` holds
/// why it did not happen: the coordinator's refusal (without `ERR `), or why
/// it could not be asked.
pub async fn run(coordinator: &str, op: Op, addr: &str) -> Result<(), String> {
    let command = match op {
        Op::AddNode => "MRC.ADDNODE",
        Op::RemoveNode => "MRC.REMOVENODE",
    };
    let mut client = Client::connect(coordinator)
        .await
        .map_err(|err| format!("cannot connect to the coordinator at {coordinator}: {err}"))?;
    let reply = client
        .command([command.to_owned(), addr.to_owned()])
        .await
        .map_err(|err| format!("the connection to the coordinator failed: {err}"))?;
    match reply {
        Frame::Simple(text) if text == "OK" => Ok(()),
        Frame::Error(text) => {
            let text = String::from_utf8_lossy(&text).into_owned();
            Err(text.strip_prefix("ERR ").unwrap_or(&text).to_owned())
        }
        other => Err(format!("unexpected reply from the coordinator: {other:?}")),
    }
}
