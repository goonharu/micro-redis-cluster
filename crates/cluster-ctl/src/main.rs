//! `cluster-ctl`: the operator's command line for a cluster.

use std::process::ExitCode;

use clap::{Parser, Subcommand};
use cluster_ctl::status;
use mrc_common::advertise;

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
    /// Show the epoch, the nodes with their key counts, and any change underway.
    Status {
        /// Print JSON instead of a table.
        #[arg(long)]
        json: bool,
    },
}

#[tokio::main]
async fn main() -> ExitCode {
    let args = Args::parse();
    let Cmd::Status { json } = args.command;
    match status::fetch(&args.coordinator).await {
        Ok(status) if json => println!("{:#}", status::json(&status)),
        Ok(status) => print!("{}", status::table(&status)),
        Err(err) => {
            eprintln!("cluster-ctl: coordinator at {}: {err}", args.coordinator);
            return ExitCode::FAILURE;
        }
    }
    ExitCode::SUCCESS
}
