//! Single-thread stream bus benchmark. Run in release mode on a pinned CPU.
//! Each sample includes admission and draining, with inputs prepared in advance.
use rekuiper_core::{model::StreamRecord, BusPredicate, StreamBus, SubscriberFilter};
use serde_json::json;
use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::Instant,
};

#[derive(Copy, Clone)]
enum Route {
    All,
    Equality,
    Range,
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    use Route::*;
    let rounds = std::env::args()
        .nth(1)
        .map_or(3, |s| s.parse::<usize>().unwrap());
    // Size zero exercises the one-record async API.
    for (name, rules, batch, route, total) in [
        ("send", 1usize, 0usize, All, 1_000_000usize),
        ("batch1", 1, 1, All, 600_000),
        ("batch32", 1, 32, All, 2_097_152),
        ("batch512", 1, 512, All, 2_097_152),
        ("single_filter", 1, 512, Range, 2_097_152),
        ("broadcast4", 4, 128, All, 524_288),
        ("range8", 8, 128, Range, 262_144),
        ("eq4", 4, 128, Equality, 524_288),
        ("eq8", 8, 128, Equality, 262_144),
        ("eq128", 128, 128, Equality, 65_536),
        ("eq2000", 2000, 512, Equality, 8192),
        ("eq2500", 2500, 512, Equality, 8192),
        ("eq2000_send", 2000, 0, Equality, 1024),
    ] {
        let bus = StreamBus::new();
        let tx = bus.get_or_create("s");
        let mut receivers = Vec::new();
        let mut counts = Vec::new();
        for id in 0..rules {
            let counter = Arc::new(AtomicU64::new(0));
            let filter = |predicate| SubscriberFilter {
                predicate,
                source_in_counter: Arc::default(),
                filtered_counter: counter.clone(),
            };
            let rx = match route {
                All => bus.subscribe_with_capacity("s", 512),
                Equality => bus.subscribe_filtered_with_capacity(
                    "s",
                    filter(BusPredicate::FieldEq {
                        field: "dev".into(),
                        value: json!(id),
                    }),
                    512,
                ),
                Range => bus.subscribe_filtered_with_capacity(
                    "s",
                    filter(BusPredicate::FieldGt {
                        field: "temp".into(),
                        threshold: 49.0,
                    }),
                    512,
                ),
            };
            receivers.push(rx);
            counts.push(counter);
        }
        let size: usize = batch.max(1);
        let inputs: Vec<_> = (0..total.min(8192))
            .map(|i| {
                StreamRecord::new(HashMap::from([
                    ("dev".into(), json!(i % rules)),
                    ("temp".into(), json!(i % 100)),
                    ("seq".into(), json!(i)),
                ]))
            })
            .collect();
        let expected: usize = (0..total)
            .map(|i| match route {
                All => rules,
                Equality => 1,
                Range => usize::from(i % inputs.len() % 100 > 49) * rules,
            })
            .sum();
        for round in 0..=rounds {
            let start = Instant::now();
            let mut delivered = 0;
            for offset in (0..total).step_by(size) {
                let pos = offset % inputs.len();
                if batch == 0 {
                    tx.send(inputs[pos].clone()).await.unwrap();
                } else {
                    tx.send_batch(inputs[pos..pos + size].to_vec())
                        .await
                        .unwrap();
                }
                if matches!(route, Equality) && batch == 0 {
                    delivered += usize::from(receivers[pos % rules].try_recv().is_ok());
                } else {
                    for rx in &mut receivers {
                        while rx.try_recv().is_ok() {
                            delivered += 1;
                        }
                    }
                }
            }
            let elapsed = start.elapsed();
            assert_eq!(delivered, expected, "{name}");
            let rejected: u64 = counts.iter().map(|c| c.swap(0, Ordering::Relaxed)).sum();
            assert_eq!(rejected as usize + delivered, total * rules);
            if round > 0 {
                println!(
                    "{name},{round},{total},{delivered},{:.3}",
                    elapsed.as_nanos() as f64 / total as f64
                );
            }
        }
    }
}
