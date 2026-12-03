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

/// How long anything may take before the test fails (D7e: generous).
pub const LIMIT: Duration = Duration::from_secs(10);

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
