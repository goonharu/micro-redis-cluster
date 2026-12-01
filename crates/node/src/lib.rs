//! Micro-Redis Cluster storage node: one actor owns all of the node's data
//! and runs its commands one at a time (D1).

pub mod actor;
pub mod db;
