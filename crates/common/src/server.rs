//! Accept loop shared by node, router and coordinator (M1 G5; Mini 2 D4a): one
//! task per connection, unique connection ids, and a cap on simultaneous
//! clients. What a connection does is up to the caller.

use std::future::Future;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use futures_util::SinkExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;
use tokio_util::codec::Framed;
use tracing::{Instrument, debug, error, info, warn};

use crate::resp::{Frame, RespCodec};

/// Redis's default `maxclients` (Mini 2 D4a).
pub const DEFAULT_MAX_CLIENTS: usize = 10_000;

/// The error a connection over the cap gets before it is closed (Mini 2 D4a).
pub const OVER_CAP: &str = "ERR max number of clients reached";

/// How long the accept loop sleeps after a failed `accept` (Mini 2 D4a).
const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_millis(100);

/// Server settings. Only the client cap is configurable (tests lower it).
#[derive(Debug, Clone)]
pub struct ServerConfig {
    pub max_clients: usize,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            max_clients: DEFAULT_MAX_CLIENTS,
        }
    }
}

/// Globally unique connection id, used to tell connections apart in logs.
static NEXT_CONNECTION_ID: AtomicU64 = AtomicU64::new(1);

fn next_connection_id() -> u64 {
    NEXT_CONNECTION_ID.fetch_add(1, Ordering::Relaxed)
}

/// Listen on `bind:port`, or say readably why not (Mini 2 D4g).
pub async fn bind(bind: &str, port: u16) -> Result<TcpListener, String> {
    TcpListener::bind((bind, port)).await.map_err(|err| {
        let addr = format!("{bind}:{port}");
        if err.kind() == io::ErrorKind::AddrInUse {
            format!(
                "cannot listen on {addr}: address already in use (another process, \
                 perhaps another part of the cluster or a real Redis, has this \
                 port); pick another with --port"
            )
        } else {
            format!("cannot listen on {addr}: {err}")
        }
    })
}

/// Run the accept loop on `listener`, serving each connection with
/// `handle(id, stream)` in its own task. Never returns: a failed accept is
/// logged and retried after a short pause (Mini 2 D4a).
///
/// Connection tasks stay in the caller's tracing span, so their log lines keep
/// its role and address (D6a).
pub async fn run<H, F>(listener: TcpListener, config: ServerConfig, handle: H)
where
    H: Fn(u64, TcpStream) -> F,
    F: Future<Output = ()> + Send + 'static,
{
    let slots = Arc::new(Semaphore::new(config.max_clients));
    loop {
        let (stream, peer) = match listener.accept().await {
            Ok(accepted) => accepted,
            Err(err) => {
                // e.g. EMFILE ("too many open files"); keep serving.
                error!(%err, "accept failed; retrying");
                tokio::time::sleep(ACCEPT_ERROR_BACKOFF).await;
                continue;
            }
        };

        // Replies are small and go out one at a time; never hold one back.
        if let Err(err) = stream.set_nodelay(true) {
            debug!(%peer, %err, "could not set TCP_NODELAY");
        }

        // The permit lives as long as the connection task, so the count of
        // live clients is exact and needs no manual decrement.
        let Ok(permit) = Arc::clone(&slots).try_acquire_owned() else {
            warn!(%peer, max = config.max_clients, "client cap reached; rejecting");
            tokio::spawn(reject_over_cap(stream).in_current_span());
            continue;
        };

        let id = next_connection_id();
        debug!(id, %peer, "connection accepted");
        let connection = handle(id, stream);
        tokio::spawn(
            async move {
                connection.await;
                debug!(id, %peer, "connection closed");
                drop(permit);
            }
            .in_current_span(),
        );
    }
}

/// Tell the client why it is being turned away, then close (Mini 2 D4a).
async fn reject_over_cap(stream: TcpStream) {
    let mut framed = Framed::new(stream, RespCodec::new());
    let reply = Frame::Error(OVER_CAP.into());
    if let Err(err) = framed.send(reply).await {
        debug!(%err, "could not deliver over-cap error");
    }
}

/// Log where the server is listening.
pub fn log_listening(listener: &TcpListener) {
    match listener.local_addr() {
        Ok(addr) => info!(%addr, "listening"),
        Err(err) => warn!(%err, "listening (address unknown)"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn connection_ids_are_unique_and_increasing() {
        let a = next_connection_id();
        let b = next_connection_id();
        let c = next_connection_id();
        assert!(a < b && b < c);
    }

    #[test]
    fn default_cap_is_redis_default() {
        assert_eq!(ServerConfig::default().max_clients, 10_000);
    }
}
