//! The node's server: the shared accept loop (M1 G5) over the node's one actor
//! (D1).

use std::sync::Arc;

pub use mrc_common::server::ServerConfig;
use tokio::net::TcpListener;

use crate::actor;
use crate::connection;

/// Serve a fresh, empty node, known as `addr` (M1 G9), on `listener`. Never
/// returns.
pub async fn run(listener: TcpListener, addr: &str, config: ServerConfig) {
    let addr: Arc<str> = addr.into();
    // The actor lives as long as this loop; connections get clones of its
    // handle.
    let node = actor::spawn(Arc::clone(&addr));
    mrc_common::server::run(listener, config, |id, stream| {
        connection::handle(id, stream, node.clone(), Arc::clone(&addr))
    })
    .await;
}
