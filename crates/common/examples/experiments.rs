//! Ring experiments with the real ring code (M5, smallest version): balance
//! across nodes for several virtual-node counts, and how many keys move on a
//! membership change compared with the ideal and with naive hash mod N.
//! Prints markdown tables.
//!
//! Run: `cargo run --release -p mrc-common --example experiments`

use std::collections::HashMap;

use mrc_common::ring::{Ring, key_position};

const KEYS: usize = 100_000;

fn keys() -> Vec<String> {
    (0..KEYS).map(|i| format!("key:{i}")).collect()
}

fn nodes(n: u16) -> Vec<String> {
    (1..=n).map(|i| format!("127.0.0.1:{}", 7000 + i)).collect()
}

fn ring(members: &[String], vnodes: u32) -> Ring {
    Ring::new(members.iter().map(String::as_str), vnodes)
}

/// The owner of every key under `ring`.
fn owners(ring: &Ring, keys: &[String]) -> Vec<String> {
    keys.iter()
        .map(|key| {
            ring.owner(key.as_bytes())
                .map_or_else(String::new, |id| id.to_string())
        })
        .collect()
}

/// The owner of every key under naive `hash mod N`.
fn modulo(members: &[String], keys: &[String]) -> Vec<String> {
    let n = members.len() as u64;
    keys.iter()
        .map(|key| members[(key_position(key.as_bytes()) % n) as usize].clone())
        .collect()
}

fn moved(before: &[String], after: &[String]) -> f64 {
    let moved = before.iter().zip(after).filter(|(b, a)| b != a).count();
    moved as f64 / before.len() as f64
}

fn main() {
    let keys = keys();

    println!("## Balance: {KEYS} keys on 3 nodes\n");
    println!("| V | 127.0.0.1:7001 | 127.0.0.1:7002 | 127.0.0.1:7003 | max/avg |");
    println!("|---|---|---|---|---|");
    let three = nodes(3);
    for vnodes in [1, 10, 100, 1000] {
        let mut count: HashMap<String, usize> = HashMap::new();
        for owner in owners(&ring(&three, vnodes), &keys) {
            *count.entry(owner).or_default() += 1;
        }
        let per: Vec<usize> = three
            .iter()
            .map(|n| count.get(n).copied().unwrap_or(0))
            .collect();
        let max = per.iter().copied().max().unwrap_or(0) as f64;
        let avg = KEYS as f64 / three.len() as f64;
        println!(
            "| {vnodes} | {} | {} | {} | {:.3} |",
            per[0],
            per[1],
            per[2],
            max / avg
        );
    }

    println!("\n## Movement at V = 100: fraction of {KEYS} keys that change owner\n");
    println!("| Change | Consistent hashing | Ideal | hash mod N |");
    println!("|---|---|---|---|");
    let four = nodes(4);
    let (r3, r4) = (ring(&three, 100), ring(&four, 100));
    let (o3, o4) = (owners(&r3, &keys), owners(&r4, &keys));
    let (m3, m4) = (modulo(&three, &keys), modulo(&four, &keys));
    println!(
        "| add a 4th node (3 -> 4) | {:.3} | {:.3} (1/4) | {:.3} |",
        moved(&o3, &o4),
        1.0 / 4.0,
        moved(&m3, &m4)
    );
    // Remove 127.0.0.1:7001 from four nodes.
    let without: Vec<String> = four[1..].to_vec();
    let (ow, mw) = (owners(&ring(&without, 100), &keys), modulo(&without, &keys));
    println!(
        "| remove 1 of 4 (4 -> 3) | {:.3} | {:.3} (1/4) | {:.3} |",
        moved(&o4, &ow),
        1.0 / 4.0,
        moved(&m4, &mw)
    );
}
