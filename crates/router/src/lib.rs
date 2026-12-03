//! Micro-Redis Cluster router: forwards client commands to the nodes that own
//! their keys.

pub mod fetch;
pub mod pool;
pub mod routing;
pub mod server;
pub mod startup;
