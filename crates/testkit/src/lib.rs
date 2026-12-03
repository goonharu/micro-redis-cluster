//! Test-only helpers (D7b, D7c, M1 G4, M3-G12): a whole cluster as tasks in
//! the test's own process, a TCP proxy that holds, delays or cuts traffic on
//! command, a fake coordinator whose ring the test sets, and a checked client
//! workload.
// Test code: a failed helper should fail the test (Mini 2 D3h).
#![allow(clippy::unwrap_used, clippy::expect_used)]

pub mod cluster;
pub mod coordinator;
pub mod proxy;
pub mod workload;

use std::future::Future;
use std::time::Duration;

use bytes::Bytes;
use mrc_common::client::Client;
use mrc_common::resp::Frame;
use tokio::time::timeout;
use tracing_subscriber::EnvFilter;

/// How long anything may take before the test fails (D7e: generous).
pub const LIMIT: Duration = Duration::from_secs(10);

/// Send the logs of every process a test starts (debug and up; `RUST_LOG`
/// overrides) to the test's own output, which `cargo test` shows only when
/// the test fails (M4-G7). Every helper that starts something calls it;
/// calling it again changes nothing.
pub fn init_logs() {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("debug"));
    // Fails only if a subscriber is already set: this one, from an
    // earlier call in the same test binary.
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_test_writer()
        .with_ansi(false)
        .try_init();
}

/// Await `future`, failing the test after [`LIMIT`].
pub async fn within<T>(future: impl Future<Output = T>) -> T {
    timeout(LIMIT, future).await.expect("timed out")
}

/// Run one command and return its reply.
pub async fn ask(client: &mut Client, parts: &[&str]) -> Frame {
    let args: Vec<Bytes> = parts
        .iter()
        .map(|part| Bytes::copy_from_slice(part.as_bytes()))
        .collect();
    within(client.command(args)).await.unwrap()
}

/// A bulk string.
pub fn bulk(text: &str) -> Frame {
    Frame::Bulk(Bytes::copy_from_slice(text.as_bytes()))
}

/// `+OK`.
pub fn ok() -> Frame {
    Frame::Simple("OK".into())
}
