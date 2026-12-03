//! The coordinator's server: the shared accept loop (M1 G5) over the ring
//! description, which is published only once every node has installed it
//! (D8), and the membership changes that move it on (D12).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use futures_util::future::join_all;
use mrc_common::client::Client;
use mrc_common::connection::{self, Request};
use mrc_common::info::{Info, NodeInfo};
use mrc_common::resp::Frame;
use mrc_common::ring::NodeId;
use mrc_common::ring_info::RingInfo;
pub use mrc_common::server::ServerConfig;
use mrc_common::session::{Internal, Role};
use mrc_common::status::{ClusterStatus, NodeStatus, Op};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;
use tracing::{error, info, warn};

use crate::change::Changes;
use crate::startup::{StartupError, push_first_ring};

/// How long a node may take to report its key count (D6c).
const NODE_LIMIT: Duration = Duration::from_secs(1);

/// The reply to `MRC.RING` and `MRC.STATUS` before the first ring is
/// published (D8). Routers retry it during their startup window (M1 Q1).
pub const NOT_READY: &str =
    "ERR not ready: the storage nodes have not all installed the first ring";

/// What every connection answers from.
#[derive(Debug)]
struct Coordinator {
    addr: String,
    /// The published ring and the changes to it.
    changes: Arc<Changes>,
    /// Set once every node has installed the first ring (D8): from then on it
    /// is published.
    ready: AtomicBool,
}

/// Serve on `listener`, as the coordinator at `addr`, and push `ring` to
/// every node; it is published once all have installed it. Returns only if a
/// node answers the push with a definite problem (M3-G2).
pub async fn run(
    listener: TcpListener,
    addr: &str,
    ring: RingInfo,
    config: ServerConfig,
) -> Result<(), StartupError> {
    info!(
        epoch = ring.epoch(),
        vnodes = ring.vnodes(),
        members = ?ring.members(),
        "pushing the first ring to every node"
    );
    let first = ring.clone();
    let coordinator = Arc::new(Coordinator {
        addr: addr.to_owned(),
        changes: Arc::new(Changes::new(ring)),
        ready: AtomicBool::new(false),
    });
    let serving = {
        let coordinator = Arc::clone(&coordinator);
        mrc_common::server::run(listener, config, move |id, stream| {
            handle(id, stream, Arc::clone(&coordinator))
        })
    };
    tokio::pin!(serving);
    tokio::select! {
        () = &mut serving => return Ok(()),
        pushed = push_first_ring(&first) => pushed?,
    }
    coordinator.ready.store(true, Ordering::Release);
    info!(
        epoch = first.epoch(),
        "ring published: every node has installed it"
    );
    serving.await;
    Ok(())
}

/// Serve one connection until it ends.
async fn handle(id: u64, stream: TcpStream, coordinator: Arc<Coordinator>) {
    connection::serve(id, stream, Role::Coordinator, |request| {
        coordinator.answer(id, request)
    })
    .await;
}

impl Coordinator {
    async fn answer(&self, id: u64, request: Request) -> Frame {
        match request {
            Request::Internal(Internal::Info) => Info {
                role: Role::Coordinator,
                addr: &self.addr,
                id: None,
                epoch: if self.is_ready() {
                    self.changes.ring().epoch()
                } else {
                    0
                },
                keys: None,
            }
            .to_frame(),
            Request::Internal(
                Internal::Ring | Internal::Status | Internal::AddNode(_) | Internal::RemoveNode(_),
            ) if !self.is_ready() => Frame::Error(NOT_READY.into()),
            Request::Internal(Internal::Ring) => self.changes.ring().to_frame(),
            Request::Internal(Internal::Status) => self.status().await.to_frame(),
            Request::Internal(Internal::AddNode(addr)) => {
                self.changes.request(Op::AddNode, &addr).await
            }
            Request::Internal(Internal::RemoveNode(addr)) => {
                self.changes.request(Op::RemoveNode, &addr).await
            }
            // Node commands: the session rules never let them through here.
            Request::Internal(other) => {
                let command = other.name();
                error!(
                    id,
                    command, "internal command not handled by the coordinator"
                );
                Frame::Error(
                    format!("ERR internal error: {command} is not handled by the coordinator")
                        .into(),
                )
            }
            // The session rules let no data command through (M1 G15).
            Request::Data(_) => {
                error!(id, "data command accepted by the coordinator");
                Frame::Error("ERR internal error: the coordinator holds no data".into())
            }
        }
    }

    fn is_ready(&self) -> bool {
        self.ready.load(Ordering::Acquire)
    }

    /// The cluster's state (M1 G12, D12f), with every node's key count
    /// fetched now, all at once: the published ring's members, plus the node
    /// being added or removed during a change (M3-G10).
    async fn status(&self) -> ClusterStatus {
        let (ring, change, last, changing) = self.changes.snapshot();
        let mut members: Vec<NodeId> = ring.members().to_vec();
        if let Some(node) = changing
            && !members.contains(&node)
        {
            members.push(node);
            members.sort();
        }
        let nodes = members.iter().map(|addr| async {
            NodeStatus {
                addr: addr.clone(),
                keys: node_keys(addr).await,
            }
        });
        ClusterStatus {
            epoch: ring.epoch(),
            nodes: join_all(nodes).await,
            change,
            last,
        }
    }
}

/// Ask one node how many keys it holds; `None` if it does not say in time.
async fn node_keys(addr: &NodeId) -> Option<i64> {
    let ask = async {
        let mut node = Client::connect(&**addr).await?;
        node.command(["MRC.INFO"]).await
    };
    match timeout(NODE_LIMIT, ask).await {
        Ok(Ok(reply)) => match NodeInfo::from_frame(&reply) {
            Ok(info) => Some(info.keys),
            Err(err) => {
                error!(node = %addr, %err, "bad MRC.INFO reply");
                None
            }
        },
        Ok(Err(err)) => {
            warn!(node = %addr, %err, "node not answering");
            None
        }
        Err(_) => {
            warn!(node = %addr, "node not answering: no reply within 1s");
            None
        }
    }
}
