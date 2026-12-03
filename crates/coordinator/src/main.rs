//! `mrc-coordinator`: keeps the cluster's ring.

use std::process::ExitCode;

use clap::Parser;
use mrc_common::ring_info::{RingInfo, VNODES};
use mrc_common::server::{bind, log_listening};
use mrc_common::session::Role;
use mrc_common::{advertise, logging};
use mrc_coordinator::server::{self, ServerConfig};
use tracing::{Instrument, error};

/// The epoch of the ring given on the command line (D5f).
const FIRST_EPOCH: i64 = 1;

/// The Micro-Redis Cluster coordinator (RESP2).
#[derive(Debug, Parser)]
#[command(version, about)]
struct Args {
    /// TCP port to listen on.
    #[arg(long)]
    port: u16,

    /// Address to bind. Use 0.0.0.0 to accept connections from other machines.
    #[arg(long, default_value = "127.0.0.1")]
    bind: String,

    /// An initial storage node, host:port. Repeat for each one; at least one.
    #[arg(long = "node", value_name = "ADDR", required = true, value_parser = advertise::parse)]
    nodes: Vec<String>,

    /// Virtual nodes per storage node, 1 to 65536.
    #[arg(
        long,
        default_value_t = 100,
        value_parser = clap::value_parser!(u32)
            .range(i64::from(*VNODES.start())..=i64::from(*VNODES.end()))
    )]
    vnodes: u32,
}

#[tokio::main]
async fn main() -> ExitCode {
    let args = Args::parse();
    logging::init();
    let addr = advertise::address(None, &args.bind, args.port);
    let span = logging::role_span(Role::Coordinator, &addr);
    serve(args, &addr).instrument(span).await
}

/// Bind and serve. Returns only if the coordinator cannot start.
async fn serve(args: Args, addr: &str) -> ExitCode {
    let members = args.nodes.into_iter().map(Into::into).collect();
    let ring = match RingInfo::new(FIRST_EPOCH, args.vnodes, members) {
        Ok(ring) => ring,
        Err(err) => {
            error!("cannot start with these --node addresses: {err}");
            return ExitCode::FAILURE;
        }
    };
    let listener = match bind(&args.bind, args.port).await {
        Ok(listener) => listener,
        Err(err) => {
            error!("{err}");
            return ExitCode::FAILURE;
        }
    };
    log_listening(&listener);
    match server::run(listener, addr, ring, ServerConfig::default()).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            error!("cannot start: {err}");
            ExitCode::FAILURE
        }
    }
}
