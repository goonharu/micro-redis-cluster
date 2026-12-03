//! Helpers shared by the node's integration tests: a real node on an
//! OS-picked port, driven with raw RESP bytes (Mini 2 tests, deduplicated).
// Each test file uses a different subset of these helpers.
#![allow(dead_code)]
// Allowed in test files only (Mini 2 D3h).
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::net::SocketAddr;
use std::time::Duration;

use mrc_node::server::{self, ServerConfig};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;

/// How long any single reply may take before the test fails.
pub const REPLY_TIMEOUT: Duration = Duration::from_secs(5);

pub const PING: &[u8] = b"*1\r\n$4\r\nPING\r\n";
pub const OK: &str = "+OK\r\n";
pub const NIL: &str = "$-1\r\n";
pub const EMPTY_ARRAY: &str = "*0\r\n";
pub const WRONGTYPE: &str =
    "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
pub const NOT_INT: &str = "-ERR value is not an integer or out of range\r\n";

/// Start a fresh node with `config` on an OS-picked port: no ring, so it
/// owns nothing yet (D9). Return its address.
pub async fn start_bare_with(config: ServerConfig) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { server::run(listener, &addr.to_string(), config).await });
    addr
}

/// Start a fresh node with the default config: no ring.
pub async fn start_bare() -> SocketAddr {
    start_bare_with(ServerConfig::default()).await
}

/// Start a node with `config` that owns every key: its ring, at epoch 1, has
/// it as the only member.
pub async fn start_with(config: ServerConfig) -> SocketAddr {
    let addr = start_bare_with(config).await;
    let id = addr.to_string();
    let mut c = Client::connect(addr).await;
    c.cmd(&["MRC.SETRING", &id, "1", "100", &id], ":1\r\n")
        .await;
    addr
}

/// Start a node with the default config that owns every key.
pub async fn start() -> SocketAddr {
    start_with(ServerConfig::default()).await
}

/// Encode a command as a RESP array of bulk strings.
pub fn encode(parts: &[&str]) -> Vec<u8> {
    let raw: Vec<&[u8]> = parts.iter().map(|p| p.as_bytes()).collect();
    encode_raw(&raw)
}

/// Like [`encode`], for arbitrary bytes.
pub fn encode_raw(parts: &[&[u8]]) -> Vec<u8> {
    let mut out = format!("*{}\r\n", parts.len()).into_bytes();
    for part in parts {
        out.extend_from_slice(format!("${}\r\n", part.len()).as_bytes());
        out.extend_from_slice(part);
        out.extend_from_slice(b"\r\n");
    }
    out
}

/// Build the RESP reply for an array of bulk strings.
pub fn bulk_array(items: &[&str]) -> String {
    let mut out = format!("*{}\r\n", items.len());
    for item in items {
        out.push_str(&format!("${}\r\n{item}\r\n", item.len()));
    }
    out
}

/// Read exactly `expected.len()` bytes and compare.
pub async fn expect(stream: &mut TcpStream, expected: &[u8]) {
    let mut buf = vec![0u8; expected.len()];
    timeout(REPLY_TIMEOUT, stream.read_exact(&mut buf))
        .await
        .expect("timed out waiting for reply")
        .unwrap();
    assert_eq!(
        String::from_utf8_lossy(&buf),
        String::from_utf8_lossy(expected)
    );
}

/// Assert the node closes the connection (EOF) with nothing more to say.
pub async fn expect_eof(stream: &mut TcpStream) {
    let mut rest = Vec::new();
    timeout(REPLY_TIMEOUT, stream.read_to_end(&mut rest))
        .await
        .expect("timed out waiting for close")
        .unwrap();
    assert!(rest.is_empty(), "unexpected extra bytes: {rest:?}");
}

/// A connection that sends one command at a time and checks the reply.
pub struct Client(pub TcpStream);

impl Client {
    pub async fn connect(addr: SocketAddr) -> Self {
        Self(TcpStream::connect(addr).await.unwrap())
    }

    /// Send one command and check the exact reply bytes.
    pub async fn cmd(&mut self, parts: &[&str], expected: &str) {
        self.0.write_all(&encode(parts)).await.unwrap();
        let mut buf = vec![0u8; expected.len()];
        timeout(REPLY_TIMEOUT, self.0.read_exact(&mut buf))
            .await
            .expect("timed out waiting for reply")
            .unwrap();
        assert_eq!(String::from_utf8_lossy(&buf), expected, "command {parts:?}");
    }

    /// Send one command and return its reply's first line (for replies whose
    /// exact value the test cannot know in advance, such as a push length).
    pub async fn line(&mut self, parts: &[&str]) -> String {
        self.0.write_all(&encode(parts)).await.unwrap();
        let mut line = Vec::new();
        let mut byte = [0u8; 1];
        while !line.ends_with(b"\r\n") {
            timeout(REPLY_TIMEOUT, self.0.read_exact(&mut byte))
                .await
                .expect("timed out waiting for reply")
                .unwrap();
            line.push(byte[0]);
        }
        String::from_utf8(line).unwrap()
    }
}
