//! Micro-Redis Cluster router: forwards client commands to the nodes that own
//! their keys.

pub mod pool;
pub mod routing;
