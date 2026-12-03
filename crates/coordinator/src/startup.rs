//! Startup (D8): push the first ring to every initial node, and wait until
//! each has installed it. Only then may routers learn the ring, because a
//! node without it owns nothing and refuses everything (D9).

use std::fmt;

use futures_util::future::try_join_all;
use mrc_common::resp::Frame;
use mrc_common::ring::NodeId;
use mrc_common::ring_info::RingInfo;
use mrc_common::ring_push::{RingPush, SETRING};
use tracing::info;

use crate::link::NodeLink;

/// A definite reason the coordinator cannot start (M3-G2): exit 1.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StartupError(pub String);

impl fmt::Display for StartupError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for StartupError {}

/// Push `ring` to all its members at once, each until it acknowledges. A node
/// that is down or slow is waited for (R12); a node that answers anything but
/// "now at this epoch" stops the startup (M3-G2).
pub async fn push_first_ring(ring: &RingInfo) -> Result<(), StartupError> {
    let pushes = ring
        .members()
        .iter()
        .map(|id| push_one(id.clone(), ring.clone()));
    try_join_all(pushes).await?;
    Ok(())
}

async fn push_one(id: NodeId, ring: RingInfo) -> Result<(), StartupError> {
    let epoch = ring.epoch();
    let push = RingPush::new(id.clone(), ring)
        .map_err(|err| StartupError(format!("cannot push the ring to {id}: {err}")))?;
    let reply = NodeLink::new(id.clone()).call(&push.to_args(SETRING)).await;
    match reply {
        Frame::Integer(got) if got == epoch => {
            info!(node = %id, epoch, "node installed the first ring");
            Ok(())
        }
        Frame::Integer(got) => Err(StartupError(format!(
            "node {id} is at epoch {got}, not {epoch}: it already has a ring from \
             another cluster; start it again empty"
        ))),
        Frame::Error(text) => Err(StartupError(format!(
            "node {id} refused the first ring: {}",
            String::from_utf8_lossy(&text)
        ))),
        _ => Err(StartupError(format!(
            "node {id} sent a malformed reply to MRC.SETRING"
        ))),
    }
}
