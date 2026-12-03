//! A TCP proxy that holds or delays traffic on command (D7c). It models a slow
//! network or a paused process without touching production code.
//!
//! For M3 (M3-G12) it can also hold only the connections that begin with a
//! given command, and [`Proxy::cut`] a connection: the caller sees it break,
//! while the request bytes being held reach the target later, as a late copy
//! of a message the caller will have sent again.

use std::future::pending;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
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
    /// How often `cut` was called. A connection is cut once this passes the
    /// value it saw when it opened.
    cuts: watch::Sender<u64>,
    /// Set by `stop`: every new connection is closed at once.
    stopped: Arc<AtomicBool>,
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
            cuts: watch::Sender::new(0),
            stopped: Arc::default(),
        };
        let (requests, replies) = (proxy.requests.clone(), proxy.replies.clone());
        let cuts = proxy.cuts.clone();
        let stopped = Arc::clone(&proxy.stopped);
        tokio::spawn(async move {
            while let Ok((inbound, _)) = listener.accept().await {
                // Read before anything else: a cut or stop from here on cuts
                // this connection too, even while it is still being set up.
                // (`stop` sets the flag before it cuts, so one of the two
                // checks always sees it.)
                let opened_at = *cuts.borrow();
                if stopped.load(Ordering::SeqCst) {
                    drop(inbound);
                    continue;
                }
                // A target that cannot be reached closes the connection.
                let Ok(outbound) = TcpStream::connect(target).await else {
                    continue;
                };
                inbound.set_nodelay(true).unwrap();
                outbound.set_nodelay(true).unwrap();
                let conn = Arc::new(Conn {
                    first: OnceLock::new(),
                    opened_at,
                    cuts: cuts.subscribe(),
                });
                let (in_read, in_write) = inbound.into_split();
                let (out_read, out_write) = outbound.into_split();
                tokio::spawn(forward_requests(
                    in_read,
                    out_write,
                    requests.clone(),
                    Arc::clone(&conn),
                ));
                tokio::spawn(forward_replies(out_read, in_write, replies.clone(), conn));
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

    /// Hold, in `direction`, every connection whose first command is `name`
    /// (any case), from its first bytes on, until `release(direction)`. Other
    /// connections pass (M3-G12).
    pub fn hold_command(&self, direction: Direction, name: &str) {
        let name = name.to_ascii_lowercase();
        self.gate(direction)
            .0
            .send_modify(|state| state.commands.push(name));
    }

    /// Close the caller's side of every open connection: the caller sees the
    /// connection break. Request bytes held at that moment stay on the
    /// target's side and are delivered at the next `release(Requests)`, as a
    /// late copy; the target's replies are thrown away (M3-G12).
    pub fn cut(&self) {
        self.cuts.send_modify(|cuts| *cuts += 1);
    }

    /// Act as a stopped node: close every open connection, as `cut` does,
    /// and close each new one at once. The port stays taken, so nothing
    /// else can be given it (D7e).
    pub fn stop(&self) {
        self.stopped.store(true, Ordering::SeqCst);
        self.cut();
    }

    /// Hold nothing more from now on, but keep holding what is held until
    /// `release(direction)`: so a caller's retry passes while its first copy
    /// waits (M3-G12).
    pub fn hold_no_more(&self, direction: Direction) {
        self.gate(direction).0.send_modify(|state| {
            state.mode = Mode::Pass;
            state.commands.clear();
        });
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
    /// Hold the connections whose first command is one of these (lower case).
    commands: Vec<String>,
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
            state.commands.clear();
            state.held = 0;
            state.releases += 1;
        });
    }

    /// Return once the bytes that just arrived, on a connection whose first
    /// command was `first`, may go on.
    async fn pass(&self, first: Option<&str>) {
        let mut state = self.0.subscribe();
        let (mut held_at, mut delay) = (None, Duration::ZERO);
        self.0.send_modify(|state| {
            delay = state.delay;
            let chosen = first.is_some_and(|name| state.commands.iter().any(|c| c == name));
            if matches!(state.mode, Mode::Pass) && !chosen {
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

/// What both directions of one connection share.
#[derive(Debug)]
struct Conn {
    /// The connection's first command name, lower case, once known (`None`
    /// if its first bytes were not a whole command).
    first: OnceLock<Option<String>>,
    /// The proxy's cut count when the connection opened.
    opened_at: u64,
    cuts: watch::Receiver<u64>,
}

impl Conn {
    fn first(&self) -> Option<&str> {
        self.first.get().and_then(Option::as_deref)
    }

    /// Resolve once the connection is cut; never, if the proxy is gone.
    async fn cut(&self) {
        let mut cuts = self.cuts.clone();
        let opened_at = self.opened_at;
        if cuts.wait_for(|cuts| *cuts > opened_at).await.is_err() {
            pending::<()>().await;
        }
    }
}

/// Copy requests from the caller to the target, until either side closes.
/// When cut, stop reading from the caller at once; bytes already read still
/// go to the target once the gate lets them (the late copy).
async fn forward_requests(
    from: OwnedReadHalf,
    mut to: OwnedWriteHalf,
    gate: Gate,
    conn: Arc<Conn>,
) {
    let mut from = Some(from);
    let mut buf = vec![0; 64 * 1024];
    while let Some(reader) = from.as_mut() {
        let read = tokio::select! {
            read = reader.read(&mut buf) => match read {
                Ok(0) | Err(_) => break,
                Ok(read) => read,
            },
            () = conn.cut() => break,
        };
        let _ = conn.first.set(command_name(&buf[..read]));
        let pass = gate.pass(conn.first());
        tokio::pin!(pass);
        tokio::select! {
            () = &mut pass => {}
            () = conn.cut() => {
                // Close the caller's side now; deliver later.
                from = None;
                pass.await;
            }
        }
        if to.write_all(&buf[..read]).await.is_err() {
            break;
        }
    }
    let _ = to.shutdown().await;
}

/// Copy replies from the target to the caller, until either side closes.
/// When cut, close the caller's side and throw away whatever the target still
/// sends, so the target is never blocked writing.
async fn forward_replies(mut from: OwnedReadHalf, to: OwnedWriteHalf, gate: Gate, conn: Arc<Conn>) {
    let mut to = Some(to);
    let mut buf = vec![0; 64 * 1024];
    loop {
        let read = tokio::select! {
            read = from.read(&mut buf) => match read {
                Ok(0) | Err(_) => break,
                Ok(read) => read,
            },
            () = conn.cut(), if to.is_some() => {
                to = None;
                continue;
            }
        };
        let Some(writer) = to.as_mut() else {
            continue;
        };
        tokio::select! {
            () = gate.pass(conn.first()) => {
                if writer.write_all(&buf[..read]).await.is_err() {
                    break;
                }
            }
            () = conn.cut() => to = None,
        }
    }
    if let Some(mut writer) = to {
        let _ = writer.shutdown().await;
    }
}

/// The command name at the start of `bytes`, lower case, if they begin with
/// a whole RESP array's first bulk string (`*<n>\r\n$<len>\r\n<name>\r\n`).
fn command_name(bytes: &[u8]) -> Option<String> {
    let rest = bytes.strip_prefix(b"*")?;
    let rest = &rest[rest.windows(2).position(|w| w == b"\r\n")? + 2..];
    let rest = rest.strip_prefix(b"$")?;
    let end = rest.windows(2).position(|w| w == b"\r\n")?;
    let len: usize = std::str::from_utf8(&rest[..end]).ok()?.parse().ok()?;
    let name = rest.get(end + 2..end + 2 + len)?;
    Some(String::from_utf8_lossy(name).to_ascii_lowercase())
}
