//! `cluster-ctl`: the operator's command line for a cluster.

use std::process::ExitCode;

use clap::{Parser, Subcommand};
use cluster_ctl::{change, status};
use mrc_common::advertise;
use mrc_common::status::Op;

/// Control a Micro-Redis Cluster through its coordinator.
#[derive(Debug, Parser)]
#[command(version, about)]
struct Args {
    /// The coordinator's address, host:port.
    #[arg(
        long,
        value_name = "ADDR",
        default_value = "127.0.0.1:7070",
        value_parser = advertise::parse
    )]
    coordinator: String,

    #[command(subcommand)]
    command: Cmd,
}

#[derive(Debug, Subcommand)]
enum Cmd {
    /// Add a running, empty node to the cluster; returns once it has finished.
    AddNode {
        /// The node's address, host:port: also its ID in the ring.
        addr: String,
    },
    /// Remove a node from the cluster; returns once its keys have moved.
    RemoveNode {
        /// The node's address, host:port, as the ring knows it.
        addr: String,
    },
    /// Show the epoch, the nodes with their key counts, and any change underway.
    Status {
        /// Print JSON instead of a table.
        #[arg(long)]
        json: bool,
    },
}

/// Exit codes (D12b): 0 done, 1 refused or failed, 2 usage error (clap's).
#[tokio::main]
async fn main() -> ExitCode {
    let args = Args::parse();
    let (op, addr) = match args.command {
        Cmd::Status { json } => return show_status(&args.coordinator, json).await,
        Cmd::AddNode { addr } => (Op::AddNode, addr),
        Cmd::RemoveNode { addr } => (Op::RemoveNode, addr),
    };
    match change::run(&args.coordinator, op, &addr).await {
        Ok(()) => {
            println!("{op} {addr}: finished");
            ExitCode::SUCCESS
        }
        Err(reason) => {
            eprintln!("cluster-ctl: {op} {addr}: {reason}");
            ExitCode::FAILURE
        }
    }
}

async fn show_status(coordinator: &str, json: bool) -> ExitCode {
    match status::fetch(coordinator).await {
        Ok(status) if json => println!("{:#}", status::json(&status)),
        Ok(status) => print!("{}", status::table(&status)),
        Err(err) => {
            eprintln!("cluster-ctl: coordinator at {coordinator}: {err}");
            return ExitCode::FAILURE;
        }
    }
    ExitCode::SUCCESS
}
