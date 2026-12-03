//! Steps 2-3 of a change (D10, MIGRATION.md section 5): copy every frozen key
//! from its source to its owner under the next ring. Sources are copied one
//! after another (M3-G9); each EXPORT chunk is split by owner, and each part
//! is imported into its target. Nothing here is ever undone: every message
//! is idempotent, and a failing one is retried until it succeeds (D12e, R4).

use std::collections::BTreeMap;

use bytes::Bytes;
use mrc_common::resp::Frame;
use mrc_common::ring::NodeId;
use mrc_common::ring_info::RingInfo;
use mrc_common::transfer::{CHUNK_KEYS, Chunk, Entry, ExportRequest, ImportRequest};
use tracing::{debug, info};

use crate::link::Links;

/// Copy `source`'s snapshot (frozen for `next`) to the targets under `next`.
/// `copied(n)` is told about every `n` keys a target has stored; `stuck` as
/// for [`crate::link::NodeLink::call_until`].
pub async fn copy_source(
    links: &mut Links,
    source: &NodeId,
    next: &RingInfo,
    copied: &impl Fn(u64),
    stuck: &impl Fn(Option<String>),
) {
    let ring = next.ring();
    let epoch = next.epoch();
    let mut cursor = 0;
    let mut total = 0_u64;
    loop {
        let request = ExportRequest {
            epoch,
            cursor,
            count: CHUNK_KEYS,
        };
        // Every key must be moving away from the source: a key the source
        // still owns under `next` would mean a node bug (and copying it would
        // be harmless, but the snapshot is not what PREPARE promised).
        let accept = |reply: &Frame| -> Result<(u64, BTreeMap<NodeId, Vec<Entry>>), String> {
            let chunk = Chunk::from_frame(reply).map_err(|err| err.to_string())?;
            let mut parts: BTreeMap<NodeId, Vec<Entry>> = BTreeMap::new();
            for entry in &chunk.entries {
                match ring.owner(&entry.key) {
                    Some(owner) if owner != source => {
                        parts.entry(owner.clone()).or_default().push(entry.clone());
                    }
                    _ => return Err("a key that does not move away".into()),
                }
            }
            Ok((chunk.next, parts))
        };
        let (next_cursor, parts) = links
            .to(source)
            .call_until(&request.to_args(), accept, stuck)
            .await;
        for (target, entries) in parts {
            let n = entries.len() as u64;
            import(links, &target, ImportRequest { epoch, entries }, stuck).await;
            copied(n);
            total += n;
        }
        if next_cursor == 0 {
            break;
        }
        cursor = next_cursor;
    }
    info!(source = %source, keys = total, epoch, "source copied");
}

/// Store one part of a chunk on `target`; it must report every key stored.
async fn import(
    links: &mut Links,
    target: &NodeId,
    request: ImportRequest,
    stuck: &impl Fn(Option<String>),
) {
    let expected = request.entries.len();
    let args: Vec<Bytes> = request.to_args();
    let accept = |reply: &Frame| match reply {
        Frame::Integer(n) if usize::try_from(*n).is_ok_and(|n| n == expected) => Ok(()),
        Frame::Error(text) => Err(String::from_utf8_lossy(text).into_owned()),
        _ => Err(format!("a malformed reply, not :{expected}")),
    };
    links.to(target).call_until(&args, accept, stuck).await;
    debug!(target = %target, keys = expected, "imported a chunk");
}
