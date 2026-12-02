//! A TCP proxy that holds or delays traffic on command (D7c). It models a slow
//! network or a paused process without touching production code.

use std::net::SocketAddr;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::time::sleep;

use crate::within;

/// Which way traffic flows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Direction {
    /// From whoever connected, to the target.
    Requests,
    /// From the target, back.
    Replies,
}

/// A running proxy in front of one target. It stops with the test's runtime.
#[derive(Debug)]
pub struct Proxy {
    addr: SocketAddr,
    requests: Gate,
    replies: Gate,
}

impl Proxy {
    /// Start a proxy on an OS-picked port. Traffic passes freely until told
    /// otherwise.
    pub async fn start(target: SocketAddr) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy = Self {
            addr: listener.local_addr().unwrap(),
            requests: Gate::default(),
            replies: Gate::default(),
        };
        let (requests, replies) = (proxy.requests.clone(), proxy.replies.clone());
        tokio::spawn(async move {
            while let Ok((inbound, _)) = listener.accept().await {
                // A target that cannot be reached closes the connection.
                let Ok(outbound) = TcpStream::connect(target).await else {
                    continue;
                };
                inbound.set_nodelay(true).unwrap();
                outbound.set_nodelay(true).unwrap();
                let (in_read, in_write) = inbound.into_split();
                let (out_read, out_write) = outbound.into_split();
                tokio::spawn(pump(in_read, out_write, requests.clone()));
                tokio::spawn(pump(out_read, in_write, replies.clone()));
            }
        });
        proxy
    }

    /// Where to connect instead of the target.
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// Hold everything that arrives from now on, on every connection.
    pub fn hold(&self, direction: Direction) {
        self.gate(direction).set_mode(Mode::HoldAll);
    }

    /// Hold only the next bytes to arrive. Their connection stalls; the others
    /// go on.
    pub fn hold_next(&self, direction: Direction) {
        self.gate(direction).set_mode(Mode::HoldNext);
    }

    /// Let everything held go on, and hold nothing more.
    pub fn release(&self, direction: Direction) {
        self.gate(direction).release();
    }

    /// Delay everything that arrives from now on by `delay`.
    pub fn delay(&self, direction: Direction, delay: Duration) {
        self.gate(direction).0.send_modify(|s| s.delay = delay);
    }

    /// Wait until something is being held.
    pub async fn wait_held(&self, direction: Direction) {
        let mut state = self.gate(direction).0.subscribe();
        within(state.wait_for(|s| s.held > 0)).await.unwrap();
    }

    fn gate(&self, direction: Direction) -> &Gate {
        match direction {
            Direction::Requests => &self.requests,
            Direction::Replies => &self.replies,
        }
    }
}

#[derive(Debug, Clone, Copy, Default)]
enum Mode {
    #[default]
    Pass,
    HoldNext,
    HoldAll,
}

#[derive(Debug, Default)]
struct State {
    mode: Mode,
    delay: Duration,
    /// How many connections are being held.
    held: usize,
    /// How often `release` was called; held bytes wait for the next time.
    releases: u64,
}

/// What traffic in one direction passes through.
#[derive(Debug, Clone, Default)]
struct Gate(watch::Sender<State>);

impl Gate {
    fn set_mode(&self, mode: Mode) {
        self.0.send_modify(|state| state.mode = mode);
    }

    fn release(&self) {
        self.0.send_modify(|state| {
            state.mode = Mode::Pass;
            state.held = 0;
            state.releases += 1;
        });
    }

    /// Return once the bytes that just arrived may go on.
    async fn pass(&self) {
        let mut state = self.0.subscribe();
        let (mut held_at, mut delay) = (None, Duration::ZERO);
        self.0.send_modify(|state| {
            delay = state.delay;
            if matches!(state.mode, Mode::Pass) {
                return;
            }
            if matches!(state.mode, Mode::HoldNext) {
                state.mode = Mode::Pass;
            }
            state.held += 1;
            held_at = Some(state.releases);
        });
        if let Some(held_at) = held_at {
            state.wait_for(|s| s.releases > held_at).await.unwrap();
        }
        if !delay.is_zero() {
            sleep(delay).await;
        }
    }
}

/// Copy one direction of one connection, until either side closes.
async fn pump(mut from: OwnedReadHalf, mut to: OwnedWriteHalf, gate: Gate) {
    let mut buf = vec![0; 64 * 1024];
    loop {
        let read = match from.read(&mut buf).await {
            Ok(0) | Err(_) => break,
            Ok(read) => read,
        };
        gate.pass().await;
        if to.write_all(&buf[..read]).await.is_err() {
            break;
        }
    }
    let _ = to.shutdown().await;
}
