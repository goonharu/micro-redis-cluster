//! The router's server: the shared accept loop (M1 G5) over a [`Router`].

use std::sync::Arc;

use mrc_common::connection::{self, Request};
use mrc_common::info::Info;
use mrc_common::resp::Frame;
pub use mrc_common::server::ServerConfig;
use mrc_common::session::{Internal, Role};
use tokio::net::{TcpListener, TcpStream};
use tracing::error;

use crate::routing::Router;

/// Serve clients on `listener`, as the router known as `addr` (M1 G9). Never
/// returns.
pub async fn run(listener: TcpListener, addr: &str, router: Router, config: ServerConfig) {
    let addr: Arc<str> = addr.into();
    let router = Arc::new(router);
    mrc_common::server::run(listener, config, |id, stream| {
        handle(id, stream, Arc::clone(&router), Arc::clone(&addr))
    })
    .await;
}

/// Serve one connection until it ends.
async fn handle(id: u64, stream: TcpStream, router: Arc<Router>, addr: Arc<str>) {
    connection::serve(id, stream, Role::Router, |request| {
        answer(id, &router, &addr, request)
    })
    .await;
}

async fn answer(id: u64, router: &Router, addr: &str, request: Request) -> Frame {
    match request {
        Request::Data(command) => router.execute(command).await,
        Request::Internal(Internal::Info) => Info {
            role: Role::Router,
            addr,
            id: None,
            epoch: router.epoch(),
            keys: None,
        }
        .to_frame(),
        // The session rules let no other internal command through to a router.
        Request::Internal(other) => {
            let command = other.name();
            error!(id, command, "internal command accepted by a router");
            Frame::Error(format!("ERR internal error: {command} is not handled by a router").into())
        }
    }
}
