//! The internal client (D1.1): how one of our processes calls another. One
//! request at a time per connection; there is no timeout and no retry here
//! (Q7, D11).

use std::io;

use bytes::{Bytes, BytesMut};
use futures_util::{SinkExt, StreamExt};
use tokio::net::{TcpStream, ToSocketAddrs};
use tokio_util::codec::{Decoder, Encoder, Framed};

use crate::resp::{CodecError, Frame, ReplyCodec, RespCodec};

/// One connection to another process.
#[derive(Debug)]
pub struct Client {
    conn: Framed<TcpStream, ClientCodec>,
    /// Cleared while a command is in flight and set again only once its whole
    /// reply, and nothing more, has been read.
    usable: bool,
}

impl Client {
    /// Connect to `addr`, with `TCP_NODELAY` on.
    pub async fn connect(addr: impl ToSocketAddrs) -> io::Result<Self> {
        let stream = TcpStream::connect(addr).await?;
        stream.set_nodelay(true)?;
        Ok(Self {
            conn: Framed::new(stream, ClientCodec::default()),
            usable: true,
        })
    }

    /// Send one command and wait for its reply. An error reply is
    /// `Ok(Frame::Error(..))`; `Err` means the connection failed, and whether
    /// the command was applied is unknown.
    ///
    /// After an `Err`, or if the returned future is dropped before it
    /// finishes, the connection is unusable and every later call fails without
    /// sending anything: the abandoned command's reply may still arrive, and
    /// it must never be taken for the reply to a later command (Q2).
    pub async fn command<I, A>(&mut self, args: I) -> io::Result<Frame>
    where
        I: IntoIterator<Item = A>,
        A: Into<Bytes>,
    {
        if !self.usable {
            return Err(io::Error::new(
                io::ErrorKind::NotConnected,
                "connection unusable after an earlier failed or abandoned command",
            ));
        }
        let args: Vec<Frame> = args
            .into_iter()
            .map(|arg| Frame::Bulk(arg.into()))
            .collect();
        if args.is_empty() {
            // Servers skip an empty array without replying, so waiting for
            // the reply would never end.
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "empty command"));
        }
        self.usable = false;
        self.conn
            .send(Frame::Array(args))
            .await
            .map_err(into_io_error)?;
        let reply = match self.conn.next().await {
            Some(reply) => reply.map_err(into_io_error)?,
            None => {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "connection closed before the reply",
                ));
            }
        };
        // Bytes beyond the reply answer no request of ours; they must not be
        // taken for the reply to the next one.
        self.usable = self.conn.read_buffer().is_empty();
        Ok(reply)
    }

    /// Whether another command may be sent on this connection. A pool must
    /// drop the connection when this is false (Q2).
    pub fn is_usable(&self) -> bool {
        self.usable
    }
}

fn into_io_error(err: CodecError) -> io::Error {
    match err {
        CodecError::Io(err) => err,
        CodecError::Protocol(_) => io::Error::new(io::ErrorKind::InvalidData, err),
    }
}

/// The client's side of a connection: requests out, replies in.
#[derive(Debug, Default)]
struct ClientCodec {
    requests: RespCodec,
    replies: ReplyCodec,
}

impl Encoder<Frame> for ClientCodec {
    type Error = CodecError;

    fn encode(&mut self, request: Frame, dst: &mut BytesMut) -> Result<(), CodecError> {
        self.requests.encode(request, dst)
    }
}

impl Decoder for ClientCodec {
    type Item = Frame;
    type Error = CodecError;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Frame>, CodecError> {
        self.replies.decode(src)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpSocket};
    use tokio::time::timeout;

    use super::*;

    const LIMIT: Duration = Duration::from_secs(5);
    const PING: &[u8] = b"*1\r\n$4\r\nPING\r\n";

    /// A connected client and the server's end of its connection.
    async fn pair() -> (Client, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (client, accepted) = tokio::join!(Client::connect(addr), listener.accept());
        (client.unwrap(), accepted.unwrap().0)
    }

    /// Read exactly `expected` from the client.
    async fn expect(server: &mut TcpStream, expected: &[u8]) {
        let mut buf = vec![0u8; expected.len()];
        timeout(LIMIT, server.read_exact(&mut buf))
            .await
            .expect("timed out")
            .unwrap();
        assert_eq!(buf, expected);
    }

    /// Run `PING` on the client while the server answers with raw `reply`.
    async fn ping(client: &mut Client, server: &mut TcpStream, reply: &[u8]) -> io::Result<Frame> {
        let serve = async {
            expect(server, PING).await;
            server.write_all(reply).await.unwrap();
        };
        let (result, ()) = timeout(LIMIT, async {
            tokio::join!(client.command(["PING"]), serve)
        })
        .await
        .expect("timed out");
        result
    }

    fn kind(result: io::Result<Frame>) -> io::ErrorKind {
        result.expect_err("expected an error").kind()
    }

    #[tokio::test]
    async fn commands_and_replies_round_trip() {
        let (mut client, mut server) = pair().await;
        for (raw, frame) in [
            (&b"+PONG\r\n"[..], Frame::Simple("PONG".into())),
            (b":3\r\n", Frame::Integer(3)),
            (b"$-1\r\n", Frame::NullBulk),
            (
                b"*2\r\n$1\r\na\r\n*0\r\n",
                Frame::Array(vec![
                    Frame::Bulk(Bytes::from_static(b"a")),
                    Frame::Array(vec![]),
                ]),
            ),
        ] {
            assert_eq!(ping(&mut client, &mut server, raw).await.unwrap(), frame);
        }
        assert!(client.is_usable());
    }

    #[tokio::test]
    async fn arguments_are_sent_binary_safe() {
        let (mut client, mut server) = pair().await;
        let serve = async {
            expect(
                &mut server,
                b"*3\r\n$3\r\nSET\r\n$2\r\n\r\n\r\n$2\r\n\x00\xff\r\n",
            )
            .await;
            server.write_all(b"+OK\r\n").await.unwrap();
        };
        let args = [&b"SET"[..], b"\r\n", b"\x00\xff"].map(Bytes::from_static);
        let (reply, ()) = tokio::join!(client.command(args), serve);
        assert_eq!(reply.unwrap(), Frame::Simple("OK".into()));
    }

    #[tokio::test]
    async fn an_error_reply_is_ok_and_keeps_the_connection_usable() {
        let (mut client, mut server) = pair().await;
        assert_eq!(
            ping(&mut client, &mut server, b"-ERR no\r\n")
                .await
                .unwrap(),
            Frame::Error("ERR no".into())
        );
        assert_eq!(
            ping(&mut client, &mut server, b"+PONG\r\n").await.unwrap(),
            Frame::Simple("PONG".into())
        );
    }

    #[tokio::test]
    async fn tcp_nodelay_is_on() {
        let (client, _server) = pair().await;
        assert!(client.conn.get_ref().nodelay().unwrap());
    }

    #[tokio::test]
    async fn connecting_to_a_closed_port_fails() {
        // Bound but not listening: refuses connections, and nobody else can
        // take the port meanwhile.
        let socket = TcpSocket::new_v4().unwrap();
        socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let addr = socket.local_addr().unwrap();
        assert!(Client::connect(addr).await.is_err());
    }

    #[tokio::test]
    async fn a_connection_closed_before_the_reply_is_an_error() {
        // Nothing, half a line, and half an array: none of them is a reply.
        for partial in [&b""[..], b"+PO", b"*2\r\n:1\r\n"] {
            let (mut client, mut server) = pair().await;
            let serve = async move {
                expect(&mut server, PING).await;
                server.write_all(partial).await.unwrap();
            };
            let (result, ()) = timeout(LIMIT, async {
                tokio::join!(client.command(["PING"]), serve)
            })
            .await
            .expect("timed out");
            assert!(result.is_err(), "{partial:?}");
            assert!(!client.is_usable());
            assert_eq!(
                kind(client.command(["PING"]).await),
                io::ErrorKind::NotConnected
            );
        }
    }

    #[tokio::test]
    async fn a_malformed_reply_is_an_error_and_ends_the_connection() {
        let (mut client, mut server) = pair().await;
        let result = ping(&mut client, &mut server, b"nonsense\r\n+PONG\r\n").await;
        assert_eq!(kind(result), io::ErrorKind::InvalidData);
        assert!(!client.is_usable());
        // The bytes after the garbage are never taken for a reply.
        assert_eq!(
            kind(client.command(["PING"]).await),
            io::ErrorKind::NotConnected
        );
    }

    #[tokio::test]
    async fn an_abandoned_command_makes_the_connection_unusable_q2() {
        let (mut client, mut server) = pair().await;
        // Abandon the command once the server certainly has the request.
        tokio::select! {
            _ = client.command(["GET", "a"]) => panic!("no reply was sent"),
            () = expect(&mut server, b"*2\r\n$3\r\nGET\r\n$1\r\na\r\n") => {}
        }
        assert!(!client.is_usable());
        // Its late reply arrives, and must not answer the next command.
        server.write_all(b"$5\r\nstale\r\n").await.unwrap();
        assert_eq!(
            kind(client.command(["GET", "b"]).await),
            io::ErrorKind::NotConnected
        );
        // Nothing more was sent: the server sees the close and no request.
        drop(client);
        let mut rest = Vec::new();
        // The unread late reply may turn the close into a reset.
        let _ = timeout(LIMIT, server.read_to_end(&mut rest))
            .await
            .expect("timed out");
        assert!(rest.is_empty(), "{rest:?}");
    }

    #[tokio::test]
    async fn bytes_after_a_reply_make_the_connection_unusable() {
        let (mut client, mut server) = pair().await;
        assert_eq!(
            ping(&mut client, &mut server, b"+PONG\r\n+EXTRA\r\n")
                .await
                .unwrap(),
            Frame::Simple("PONG".into())
        );
        assert!(!client.is_usable());
        assert_eq!(
            kind(client.command(["PING"]).await),
            io::ErrorKind::NotConnected
        );
    }

    #[tokio::test]
    async fn an_empty_command_is_refused_without_harm() {
        let (mut client, mut server) = pair().await;
        assert_eq!(
            kind(client.command(Vec::<Bytes>::new()).await),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(
            ping(&mut client, &mut server, b"+PONG\r\n").await.unwrap(),
            Frame::Simple("PONG".into())
        );
    }
}
