//! `mrc-router`: forwards client commands to the nodes that own their keys.

use std::process::ExitCode;

use clap::Parser;
use mrc_common::server::{bind, log_listening};
use mrc_common::session::Role;
use mrc_common::{advertise, logging};
use mrc_router::routing::Router;
use mrc_router::server::{self, ServerConfig};
use mrc_router::startup::{FETCH_LIMIT, fetch_ring};
use tracing::{Instrument, error, info};

/// A Micro-Redis Cluster router (RESP2).
#[derive(Debug, Parser)]
#[command(version, about)]
struct Args {
    /// TCP port to listen on.
    #[arg(long)]
    port: u16,

    /// Address to bind. Use 0.0.0.0 to accept connections from other machines.
    #[arg(long, default_value = "127.0.0.1")]
    bind: String,

    /// Address others reach this router at, host:port. Defaults to the bind
    /// address and port; required when binding a wildcard such as 0.0.0.0.
    #[arg(long, value_parser = advertise::parse)]
    advertise: Option<String>,

    /// The coordinator's address, host:port.
    #[arg(long, value_name = "ADDR", value_parser = advertise::parse)]
    coordinator: String,
}

#[tokio::main]
async fn main() -> ExitCode {
    let args = Args::parse();
    logging::init();
    let addr = advertise::address(args.advertise.as_deref(), &args.bind, args.port);
    let span = logging::role_span(Role::Router, &addr);
    serve(args, &addr).instrument(span).await
}

/// Fetch the ring, then bind and serve, so a router that answers can route
/// (M1 Q1). Returns only if the router cannot start.
async fn serve(args: Args, addr: &str) -> ExitCode {
    if args.advertise.is_none() && advertise::is_wildcard(&args.bind, args.port).await {
        error!(
            "binding {} needs --advertise host:port, the address others reach this router at",
            args.bind
        );
        return ExitCode::FAILURE;
    }
    let ring = match fetch_ring(&args.coordinator, FETCH_LIMIT).await {
        Ok(ring) => ring,
        Err(err) => {
            error!(
                "no ring from the coordinator at {}: {err}",
                args.coordinator
            );
            return ExitCode::FAILURE;
        }
    };
    info!(
        epoch = ring.epoch(),
        vnodes = ring.vnodes(),
        members = ?ring.members(),
        "ring installed"
    );
    let listener = match bind(&args.bind, args.port).await {
        Ok(listener) => listener,
        Err(err) => {
            error!("{err}");
            return ExitCode::FAILURE;
        }
    };
    log_listening(&listener);
    server::run(
        listener,
        addr,
        Router::new(&args.coordinator, &ring),
        ServerConfig::default(),
    )
    .await;
    ExitCode::SUCCESS
}
