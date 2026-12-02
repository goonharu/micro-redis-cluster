//! The coordinator's server: the shared accept loop (M1 G5) over a fixed ring
//! description.

use std::sync::Arc;

use mrc_common::connection::{self, Request};
use mrc_common::info::Info;
use mrc_common::resp::Frame;
use mrc_common::ring_info::RingInfo;
pub use mrc_common::server::ServerConfig;
use mrc_common::session::{Internal, Role};
use tokio::net::{TcpListener, TcpStream};
use tracing::{error, info};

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
        std::future::ready(coordinator.answer(id, &request))
    })
    .await;
}

impl Coordinator {
    fn answer(&self, id: u64, request: &Request) -> Frame {
        match request {
            Request::Internal(Internal::Info) => Info {
                role: Role::Coordinator,
                addr: &self.addr,
                epoch: self.ring.epoch(),
                keys: None,
            }
            .to_frame(),
            Request::Internal(Internal::Ring) => self.ring.to_frame(),
            // TODO(M1 step 16): the MRC.STATUS reply (M1 G12).
            Request::Internal(Internal::Status) => {
                Frame::Error("ERR MRC.STATUS is not available yet".into())
            }
            // The session rules let no data command through (M1 G15).
            Request::Data(_) => {
                error!(id, "data command accepted by the coordinator");
                Frame::Error("ERR internal error: the coordinator holds no data".into())
            }
        }
    }
}
