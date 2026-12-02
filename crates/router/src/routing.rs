//! Sending each command to the node that owns its key.

use std::collections::HashMap;

use bytes::Bytes;
use mrc_common::command::Command;
use mrc_common::resp::Frame;
use mrc_common::ring::{NodeId, Ring};
use mrc_common::ring_info::RingInfo;
use tracing::error;

use crate::pool::NodePool;

/// What a client sees when a command's node cannot answer (M1 G11).
pub const NODE_UNAVAILABLE: &str = "ERR internal error: storage node unavailable";

/// A ring and the connections to its members. Fixed in M1; live updates are
/// D8.
#[derive(Debug)]
pub struct Router {
    epoch: i64,
    ring: Ring,
    pools: HashMap<NodeId, NodePool>,
}

impl Router {
    pub fn new(info: &RingInfo) -> Self {
        let pools = info
            .members()
            .iter()
            .map(|id| (id.clone(), NodePool::new(id.clone())))
            .collect();
        Self {
            epoch: info.epoch(),
            ring: info.ring(),
            pools,
        }
    }

    /// The epoch of the ring in use.
    pub fn epoch(&self) -> i64 {
        self.epoch
    }

    /// Run one client command on the node, or nodes, that own its keys.
    pub async fn execute(&self, command: Command) -> Frame {
        let key = match &command {
            Command::Get { key }
            | Command::Set { key, .. }
            | Command::Push { key, .. }
            | Command::Llen { key }
            | Command::Lrange { key, .. } => key,
            Command::Exists { keys } => return self.exists(keys).await,
        };
        match self.owner(key) {
            Some(pool) => match pool.request(command.into_args()).await {
                Ok(reply) => reply,
                Err(_) => unavailable(),
            },
            None => unavailable(),
        }
    }

    /// EXISTS: ask each owner about its own keys, one owner after another, and
    /// add up the answers (S7). A repeated key stays repeated, so it counts
    /// each time.
    async fn exists(&self, keys: &[Bytes]) -> Frame {
        let mut by_owner: Vec<(&NodePool, Vec<Bytes>)> = Vec::new();
        for key in keys {
            let Some(pool) = self.owner(key) else {
                return unavailable();
            };
            match by_owner.iter_mut().find(|(p, _)| std::ptr::eq(*p, pool)) {
                Some((_, owned)) => owned.push(key.clone()),
                None => by_owner.push((pool, vec![key.clone()])),
            }
        }
        let mut total: i64 = 0;
        for (pool, owned) in by_owner {
            let asked = owned.len();
            let command = Command::Exists { keys: owned };
            match pool.request(command.into_args()).await {
                Ok(Frame::Integer(found)) if usize::try_from(found).is_ok_and(|n| n <= asked) => {
                    total += found;
                }
                Ok(Frame::Error(text)) => return Frame::Error(text),
                Ok(_) => {
                    // Not logged: it could hold a client's value (D6b).
                    error!(asked, "malformed EXISTS reply from a node");
                    return unavailable();
                }
                Err(_) => return unavailable(),
            }
        }
        Frame::Integer(total)
    }

    fn owner(&self, key: &[u8]) -> Option<&NodePool> {
        self.pools.get(self.ring.owner(key)?)
    }
}

fn unavailable() -> Frame {
    Frame::Error(NODE_UNAVAILABLE.into())
}
