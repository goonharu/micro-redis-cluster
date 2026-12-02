//! Log setup shared by every process (D6a, D6b): human-readable text on
//! stdout, UTC timestamps, and every line tagged with the process's role and
//! address.

use std::io::IsTerminal;

use tracing::{Span, error_span};
use tracing_subscriber::EnvFilter;

use crate::session::Role;

/// Start logging: `info` by default, `RUST_LOG` overrides it. Colors only on a
/// terminal, so log files stay plain text.
pub fn init() {
    let mut filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    // Keep the role span even under a filter that names only other modules.
    if let Ok(directive) = concat!(module_path!(), "=error").parse() {
        filter = filter.add_directive(directive);
    }
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_ansi(std::io::stdout().is_terminal())
        .init();
}

/// The span that tags a process's log lines, e.g.
/// `router{addr=127.0.0.1:6380}` (D6a). At error level, so no log level hides
/// the tag.
pub fn role_span(role: Role, addr: &str) -> Span {
    match role {
        Role::Node => error_span!("node", addr = %addr),
        Role::Router => error_span!("router", addr = %addr),
        Role::Coordinator => error_span!("coordinator", addr = %addr),
    }
}
