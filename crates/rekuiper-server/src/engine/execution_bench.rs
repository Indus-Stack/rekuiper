//! Run with taskset -c 2,4,6,8 cargo test --release -p rekuiper-server --lib execution_bench -- --ignored --nocapture
//! Times a backlogged SQL rule through enqueue. Input generation and output verification are untimed.
use super::*;
use rekuiper_sql::Parser;
use std::{sync::atomic::Ordering::Relaxed, time::Instant};
use tokio::sync::mpsc;

#[test]
#[ignore = "manual CPU-affinity benchmark"]
fn execution_bench() {
    let cpus = std::thread::available_parallelism().unwrap().get();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(cpus)
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let heavy = (0..10)
            .map(|i| format!("(v * 3 + {i}) * (v + 4) - v * 2 + 17 AS p{i}"))
            .collect::<Vec<_>>()
            .join(", ");
        for (name, sql, repeats) in [
            ("light", "SELECT seq, v + 1 AS result FROM s".into(), 24),
            ("heavy", format!("SELECT seq, {heavy} FROM s"), 5),
            (
                "filtered",
                format!("SELECT seq, {heavy} FROM s WHERE v >= 50"),
                8,
            ),
        ] {
            const N: usize = 8192;
            let stmt = Parser::new(&sql).parse_select().unwrap();
            let data = (0..N)
                .map(|i| {
                    StreamRecord::new(HashMap::from([
                        ("seq".into(), Value::from(i)),
                        ("v".into(), Value::from(i % 100)),
                    ]))
                })
                .collect::<Vec<_>>();
            let mut durations = vec![];
            for pass in 0..=repeats {
                let (tx, rx) = mpsc::channel(N);
                for rec in &data {
                    tx.try_send(rec.clone()).unwrap();
                }
                drop(tx);
                let (sink, mut out) = mpsc::channel(N);
                let counters = Arc::new(RuleCounters::default());
                let status = Arc::new(RwLock::new(RuleStatus {
                    status: "running".into(),
                    ..Default::default()
                }));
                let dlq = DlqRouter {
                    rule_id: "bench".into(),
                    on_error: OnErrorPolicy::Drop,
                    include_raw_payload: false,
                    capacity: 10,
                    counters: counters.clone(),
                    buffer: Default::default(),
                    external_sink: None,
                    rule_manager: None,
                };
                let opts = HashMap::from([("executionMode".to_string(), Value::from("auto"))]);
                let plan = execution::plan(&stmt, Some(&opts));
                let lanes = plan.max_lanes;
                let start;
                let job = if lanes > 1 {
                    let future = execution::run(
                        plan,
                        counters.clone(),
                        status,
                        stmt.clone(),
                        rx,
                        sink,
                        true,
                        dlq,
                        false,
                    );
                    start = Instant::now();
                    tokio::spawn(future)
                } else {
                    let future = run_stateless_rule(
                        counters.clone(),
                        status,
                        "bench".into(),
                        stmt.clone(),
                        rx,
                        TableManager::new(),
                        Default::default(),
                        sink,
                        true,
                        vec![],
                        EventTimeConfig::default(),
                        RuleManager::new(StreamBus::new()),
                        0,
                        dlq,
                        false,
                    );
                    start = Instant::now();
                    tokio::spawn(future)
                };
                job.await.unwrap();
                if pass > 0 {
                    durations.push(start.elapsed().as_nanos());
                }
                if lanes > 1 {
                    assert_eq!(counters.execution.read().peak_lanes, lanes);
                }
                let mut delivered = 0;
                for i in 0..N {
                    let v = i % 100;
                    if name == "filtered" && v < 50 {
                        continue;
                    }
                    let row = out.try_recv().unwrap();
                    assert_eq!(row.data["seq"], i);
                    if name == "light" {
                        assert_eq!(row.data["result"].as_f64(), Some((v + 1) as f64));
                    } else {
                        for j in 0..10 {
                            let expected = (v * 3 + j) * (v + 4) + 17 - v * 2;
                            assert_eq!(row.data[&format!("p{j}")].as_f64(), Some(expected as f64));
                        }
                    }
                    delivered += 1;
                }
                assert!(out.try_recv().is_err());
                assert_eq!(counters.source_in.load(Relaxed), N as u64);
                assert_eq!(counters.enqueued.load(Relaxed), delivered);
                assert_eq!(counters.filtered.load(Relaxed), N as u64 - delivered);
                assert_eq!(counters.exceptions.load(Relaxed), 0);
            }
            for t in durations {
                println!("sample,{cpus},{name},{N},{t}");
            }
        }
    });
}
