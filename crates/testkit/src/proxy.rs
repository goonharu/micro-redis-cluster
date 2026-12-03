//! A TCP proxy that holds or delays traffic on command (D7c). It models a slow
//! network or a paused process without touching production code.
//!
//! For M3 (M3-G12) it can also hold only the connections that begin with a
//! given command, and [`Proxy::cut`] a connection: the caller sees it break,
//! while the request bytes being held reach the target later, as a late copy
//! of a message the caller will have sent again.
//!
//! For M4 (M4-G2) it can hold the reply to a named command anywhere on a
//! connection ([`Proxy::hold_reply_to`]). It follows each connection's
//! commands and replies with common's RESP decoders; callers send one
//! request at a time, so the n-th reply answers the n-th command. Traffic
//! that is not RESP passes untouched.

use std::collections::VecDeque;
use std::future::pending;
use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use bytes::BytesMut;
use mrc_common::resp::{ReplyCodec, RespCodec};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::time::sleep;
use tokio_util::codec::Decoder;
use tracing::warn;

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
    /// How often the proxy's own connect to the target failed (M4-G6, G8).
    connect_failures: Arc<AtomicU64>,
}

impl Proxy {
    /// Start a proxy on an OS-picked port. Traffic passes freely until told
    /// otherwise.
    pub async fn start(target: SocketAddr) -> Self {
        crate::init_logs();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy = Self {
            addr: listener.local_addr().unwrap(),
            requests: Gate::default(),
            replies: Gate::default(),
            cuts: watch::Sender::new(0),
            stopped: Arc::default(),
            connect_failures: Arc::default(),
        };
        let (requests, replies) = (proxy.requests.clone(), proxy.replies.clone());
        let cuts = proxy.cuts.clone();
        let stopped = Arc::clone(&proxy.stopped);
        let connect_failures = Arc::clone(&proxy.connect_failures);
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
                let conn = Arc::new(Conn {
                    first: OnceLock::new(),
                    unanswered: Mutex::new(Some(VecDeque::new())),
                    opened_at,
                    cuts: cuts.subscribe(),
                });
                let (requests, replies) = (requests.clone(), replies.clone());
                let connect_failures = Arc::clone(&connect_failures);
                // In a task of its own, so a slow target never holds up the
                // next caller.
                tokio::spawn(async move {
                    // The caller is already connected (the OS accepted it):
                    // closing it now would look like a connection that broke
                    // after sending. So it waits, as on a slow network, while
                    // the proxy tries again (M4-G8). A cut or stop meanwhile
                    // closes it like any cut connection.
                    let outbound = tokio::select! {
                        outbound = connect_until_done(target, &connect_failures) => outbound,
                        () = conn.cut() => return,
                    };
                    inbound.set_nodelay(true).unwrap();
                    outbound.set_nodelay(true).unwrap();
                    let (in_read, in_write) = inbound.into_split();
                    let (out_read, out_write) = outbound.into_split();
                    tokio::spawn(forward_requests(
                        in_read,
                        out_write,
                        requests,
                        Arc::clone(&conn),
                    ));
                    forward_replies(out_read, in_write, replies, conn).await;
                });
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

    /// Hold the reply to every command named `name` (any case), wherever it
    /// comes on a connection, until `release(Replies)`. Other replies on
    /// other connections pass; on the same connection, later replies wait
    /// behind it (M4-G2).
    pub fn hold_reply_to(&self, name: &str) {
        let name = name.to_ascii_lowercase();
        self.replies
            .0
            .send_modify(|state| state.replies_to.push(name));
    }

    /// How often the proxy failed to connect to its target. Each failure is
    /// retried while the caller waits (M4-G8).
    pub fn connect_failures(&self) -> u64 {
        self.connect_failures.load(Ordering::SeqCst)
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
            state.replies_to.clear();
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
    /// Hold the reply to any command with one of these names (lower case;
    /// replies only).
    replies_to: Vec<String>,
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
            state.replies_to.clear();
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

    /// Return once the reply to a command named `name` may go on.
    async fn pass_reply_to(&self, name: &str) {
        let mut state = self.0.subscribe();
        let mut held_at = None;
        self.0.send_modify(|state| {
            if state.replies_to.iter().any(|c| c == name) {
                state.held += 1;
                held_at = Some(state.releases);
            }
        });
        if let Some(held_at) = held_at {
            state.wait_for(|s| s.releases > held_at).await.unwrap();
        }
    }
}

/// What both directions of one connection share.
#[derive(Debug)]
struct Conn {
    /// The connection's first command name, lower case, once known (`None`
    /// if its first bytes were not a whole command).
    first: OnceLock<Option<String>>,
    /// The names (lower case) of the commands sent to the target that have
    /// no reply yet, oldest first; `None` once the requests are not RESP.
    unanswered: Mutex<Option<VecDeque<String>>>,
    /// The proxy's cut count when the connection opened.
    opened_at: u64,
    cuts: watch::Receiver<u64>,
}

impl Conn {
    fn first(&self) -> Option<&str> {
        self.first.get().and_then(Option::as_deref)
    }

    /// Note the commands in `bytes`, about to go to the target. `codec` and
    /// `parse` carry a command split across reads.
    fn sending(&self, codec: &mut RespCodec, parse: &mut BytesMut, bytes: &[u8]) {
        let mut unanswered = self.unanswered.lock().unwrap();
        let Some(queue) = unanswered.as_mut() else {
            return;
        };
        parse.extend_from_slice(bytes);
        loop {
            match codec.decode(parse) {
                Ok(Some(args)) => {
                    let name = args.first().map_or_else(String::new, |name| {
                        String::from_utf8_lossy(name).to_ascii_lowercase()
                    });
                    queue.push_back(name);
                }
                Ok(None) => return,
                Err(_) => break,
            }
        }
        // Not RESP: nothing more is followed on this connection.
        *unanswered = None;
    }

    /// The name of the command the next whole reply answers; `None` if
    /// unknown.
    fn answered(&self) -> Option<String> {
        self.unanswered.lock().unwrap().as_mut()?.pop_front()
    }

    /// Whether this connection's commands can no longer be followed.
    fn lost(&self) -> bool {
        self.unanswered.lock().unwrap().is_none()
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

/// First pause after a failed connect to the target, and the longest
/// (M4-G8: short, so a stall that clears is noticed soon).
const CONNECT_RETRY_FIRST: Duration = Duration::from_millis(10);
const CONNECT_RETRY_MAX: Duration = Duration::from_millis(100);

/// Connect to `target`, trying again after every failure (each one counted
/// and logged) until it works.
async fn connect_until_done(target: SocketAddr, failures: &AtomicU64) -> TcpStream {
    let mut pause = CONNECT_RETRY_FIRST;
    loop {
        match TcpStream::connect(target).await {
            Ok(outbound) => return outbound,
            Err(err) => {
                let failures = failures.fetch_add(1, Ordering::SeqCst) + 1;
                warn!(%target, %err, failures, "proxy could not connect to its target; retrying");
                sleep(pause).await;
                pause = (pause * 2).min(CONNECT_RETRY_MAX);
            }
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
    let (mut codec, mut parse) = (RespCodec::new(), BytesMut::new());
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
        // Before the target can answer them.
        conn.sending(&mut codec, &mut parse, &buf[..read]);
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
    let mut frames = ReplyFrames::default();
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
        let deliver = async {
            gate.pass(conn.first()).await;
            frames.deliver(&buf[..read], writer, &gate, &conn).await
        };
        let cut = tokio::select! {
            delivered = deliver => match delivered {
                Ok(()) => false,
                Err(_) => break,
            },
            () = conn.cut() => true,
        };
        if cut {
            to = None;
        }
    }
    if let Some(mut writer) = to {
        let _ = writer.shutdown().await;
    }
}

/// One connection's replies, split into whole replies so that each can be
/// held by the command it answers (M4-G2). A reply goes on only once it is
/// whole; replies that are not RESP pass as they come.
#[derive(Debug, Default)]
struct ReplyFrames {
    codec: ReplyCodec,
    /// What the decoder has not consumed yet.
    parse: BytesMut,
    /// What has not gone to the caller yet: the same bytes as `parse`, plus
    /// those of a reply the decoder is part-way through.
    unsent: BytesMut,
    /// Set once the replies or the commands could not be followed.
    lost: bool,
}

impl ReplyFrames {
    async fn deliver(
        &mut self,
        bytes: &[u8],
        to: &mut OwnedWriteHalf,
        gate: &Gate,
        conn: &Conn,
    ) -> io::Result<()> {
        self.unsent.extend_from_slice(bytes);
        self.lost |= conn.lost();
        if !self.lost {
            self.parse.extend_from_slice(bytes);
            loop {
                match self.codec.decode(&mut self.parse) {
                    Ok(Some(_)) => {
                        let whole = self.unsent.len() - self.parse.len();
                        let reply = self.unsent.split_to(whole);
                        if let Some(name) = conn.answered() {
                            gate.pass_reply_to(&name).await;
                        }
                        to.write_all(&reply).await?;
                    }
                    Ok(None) => break,
                    Err(_) => {
                        self.lost = true;
                        break;
                    }
                }
            }
        }
        if self.lost {
            to.write_all(&self.unsent).await?;
            self.unsent.clear();
            self.parse.clear();
        }
        Ok(())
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
