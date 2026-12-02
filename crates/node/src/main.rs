//! `mrc-node`: a Micro-Redis Cluster storage node.

use std::io;
use std::process::ExitCode;

use clap::Parser;
use mrc_common::advertise;
use mrc_common::logging;
use mrc_common::server::log_listening;
use mrc_common::session::Role;
use mrc_node::server::{self, ServerConfig};
use tokio::net::TcpListener;
use tracing::{Instrument, error};

/// A Micro-Redis Cluster storage node (RESP2).
#[derive(Debug, Parser)]
#[command(version, about)]
struct Args {
    /// TCP port to listen on.
    #[arg(long)]
    port: u16,

    /// Address to bind. Use 0.0.0.0 to accept connections from other machines.
    #[arg(long, default_value = "127.0.0.1")]
    bind: String,

    /// Address others reach this node at, host:port. Defaults to the bind
    /// address and port; required when binding a wildcard such as 0.0.0.0.
    #[arg(long, value_parser = advertise::parse)]
    advertise: Option<String>,
}

#[tokio::main]
async fn main() -> ExitCode {
    let args = Args::parse();
    logging::init();
    let addr = advertise::address(args.advertise.as_deref(), &args.bind, args.port);
    let span = logging::role_span(Role::Node, &addr);
    serve(args, &addr).instrument(span).await
}

/// Bind and serve. Returns only if the node cannot start.
async fn serve(args: Args, addr: &str) -> ExitCode {
    if args.advertise.is_none() && advertise::is_wildcard(&args.bind, args.port).await {
        error!(
            "binding {} needs --advertise host:port, the address others reach this node at",
            args.bind
        );
        return ExitCode::FAILURE;
    }
    let listener = match TcpListener::bind((args.bind.as_str(), args.port)).await {
        Ok(listener) => listener,
        Err(err) => {
            error!("{}", bind_error(&args, &err));
            return ExitCode::FAILURE;
        }
    };
    log_listening(&listener);
    // Ctrl+C kills the process immediately (Mini 2 D4e); no shutdown path needed.
    server::run(listener, addr, ServerConfig::default()).await;
    ExitCode::SUCCESS
}

/// A readable reason the node cannot start (Mini 2 D4g).
fn bind_error(args: &Args, err: &io::Error) -> String {
    let addr = format!("{}:{}", args.bind, args.port);
    if err.kind() == io::ErrorKind::AddrInUse {
        format!(
            "cannot listen on {addr}: address already in use (another process, \
             perhaps a router, another node or a real Redis, has this port); \
             pick another with --port"
        )
    } else {
        format!("cannot listen on {addr}: {err}")
    }
}
