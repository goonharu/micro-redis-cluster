//! The coordinator's server: the shared accept loop (M1 G5) over a fixed ring
//! description.

use std::sync::Arc;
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
use mrc_common::status::{ClusterStatus, NodeStatus};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;
use tracing::{error, info, warn};

/// How long a node may take to report its key count (D6c).
const NODE_LIMIT: Duration = Duration::from_secs(1);

/// What every connection answers from.
#[derive(Debug)]
struct Coordinator {
    addr: String,
    ring: RingInfo,
}

/// Serve `ring` on `listener`, as the coordinator at `addr`. Never returns.
pub async fn run(listener: TcpListener, addr: &str, ring: RingInfo, config: ServerConfig) {
    info!(
        epoch = ring.epoch(),
        vnodes = ring.vnodes(),
        members = ?ring.members(),
        "ring installed"
    );
    let coordinator = Arc::new(Coordinator {
        addr: addr.to_owned(),
        ring,
    });
    mrc_common::server::run(listener, config, |id, stream| {
        handle(id, stream, Arc::clone(&coordinator))
    })
    .await;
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
                epoch: self.ring.epoch(),
                keys: None,
            }
            .to_frame(),
            Request::Internal(Internal::Ring) => self.ring.to_frame(),
            Request::Internal(Internal::Status) => self.status().await.to_frame(),
            // Node commands: the session rules never let them through here.
            // ADDNODE and REMOVENODE land here only until the coordinator runs
            // changes (M3 step 18).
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

    /// The cluster's state (M1 G12), with every node's key count fetched now,
    /// all at once.
    async fn status(&self) -> ClusterStatus {
        let nodes = self.ring.members().iter().map(|addr| async {
            NodeStatus {
                addr: addr.clone(),
                keys: node_keys(addr).await,
            }
        });
        ClusterStatus {
            epoch: self.ring.epoch(),
            nodes: join_all(nodes).await,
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
