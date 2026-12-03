//! Micro-Redis Cluster coordinator: keeps the authoritative ring and tells
//! the storage nodes about it (D8).

pub mod change;
pub mod copy;
pub mod link;
pub mod server;
pub mod startup;
pub mod validate;
