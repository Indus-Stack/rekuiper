use rekuiper_core::{
    model::StreamRecord, BusPredicate, PublishError, StreamBus, StreamReceiver, SubscriberFilter,
};
use serde_json::{json, Value};
use std::{collections::HashMap, sync::atomic::Ordering::Relaxed, time::Duration};

fn row(i: u64, extra: Value) -> StreamRecord {
    let mut fields: HashMap<String, Value> = serde_json::from_value(extra).unwrap();
    fields.insert("seq".into(), json!(i));
    StreamRecord::new(fields)
}

fn eq(v: Value) -> BusPredicate {
    BusPredicate::FieldEq {
        field: "dev".into(),
        value: v,
    }
}

fn filtered(predicate: BusPredicate) -> SubscriberFilter {
    SubscriberFilter {
        predicate,
        source_in_counter: Default::default(),
        filtered_counter: Default::default(),
    }
}

fn drain(rx: &mut StreamReceiver) -> Vec<u64> {
    let mut result = Vec::new();
    while let Ok(rec) = rx.try_recv() {
        result.push(rec.data["seq"].as_u64().unwrap());
    }
    result
}

#[tokio::test]
async fn indexed_routes_match_linear_predicates_and_counters() {
    let bus = StreamBus::new();
    let tx = bus.get_or_create("input");
    let mut filters: Vec<_> = [
        json!(0),
        json!(-0.0),
        json!(1),
        json!(1.0),
        json!(true),
        json!("1"),
        json!(-2),
        json!(9007199254740992u64),
        json!(9007199254740993u64),
        json!(u64::MAX),
        json!(null),
        json!({"x":2}),
        json!([1, 2]),
    ]
    .into_iter()
    .map(eq)
    .collect();
    filters.extend((0..12).map(|i| BusPredicate::TopicEq(format!("s/{i}"))));
    filters.push(BusPredicate::FieldNeq {
        field: "dev".into(),
        value: json!(1),
    });
    filters.push(BusPredicate::And(vec![
        eq(json!(1)),
        BusPredicate::FieldGt {
            field: "v".into(),
            threshold: 1.0,
        },
    ]));
    filters.push(BusPredicate::And(vec![
        eq(json!(1)),
        BusPredicate::TopicEq("s/0".into()),
    ]));
    let mut subs: Vec<_> = filters
        .into_iter()
        .map(|p| {
            let f = filtered(p);
            (bus.subscribe_filtered("input", f.clone()), f)
        })
        .collect();
    let mut all = bus.subscribe("input");
    let rows: Vec<_> = [
        json!({}),
        json!({"dev":0.0}),
        json!({"dev":-0.0}),
        json!({"dev":1.0}),
        json!({"dev":"1"}),
        json!({"dev":true}),
        json!({"dev":null}),
        json!({"dev":-2.0}),
        json!({"dev":9007199254740992u64}),
        json!({"dev":9007199254740993u64}),
        json!({"dev":u64::MAX}),
        json!({"dev":[1,2]}),
        json!({"dev":{"x":2}}),
        json!({"dev":1,"v":5,"__meta__":{"topic":"s/0"}}),
        json!({"__mqtt__":{"topic":"s/2"}}),
        json!({"__meta__":{},"__mqtt__":{"topic":"s/1"}}),
        json!({"error":"bad input"}),
        json!({"__error":true}),
    ]
    .into_iter()
    .enumerate()
    .map(|(i, fields)| row(i as u64, fields))
    .collect();
    for api in 0..3 {
        match api {
            0 => {
                tx.send_batch(rows.clone()).await.unwrap();
            }
            1 => {
                for r in &rows {
                    tx.send(r.clone()).await.unwrap();
                }
            }
            _ => {
                for r in &rows {
                    tx.try_send(r.clone()).unwrap();
                }
            }
        }
        for (rx, f) in &mut subs {
            let expected: Vec<_> = rows
                .iter()
                .filter(|r| {
                    f.predicate.matches(r)
                        || r.data.contains_key("error")
                        || r.data.contains_key("__error")
                })
                .map(|r| r.data["seq"].as_u64().unwrap())
                .collect();
            assert_eq!(drain(rx), expected, "api {api}, {:?}", f.predicate);
            let skipped = (rows.len() - expected.len()) as u64;
            assert_eq!(f.filtered_counter.swap(0, Relaxed), skipped);
            assert_eq!(f.source_in_counter.swap(0, Relaxed), skipped);
        }
        assert_eq!(drain(&mut all), (0..rows.len() as u64).collect::<Vec<_>>());
    }
}

#[tokio::test]
async fn single_batch_moves_filtered_rows_in_order_across_chunk_boundaries() {
    let bus = StreamBus::new();
    let tx = bus.get_or_create("s");
    let f = filtered(eq(json!(1)));
    let mut rx = bus.subscribe_filtered_with_capacity("s", f.clone(), 3);
    let mut lossy = bus.subscribe_lossy("s", 32);
    let rows: Vec<_> = (0..17).map(|i| row(i, json!({"dev":i%3}))).collect();
    let job = tokio::spawn(async move { tx.send_batch(rows).await });
    let got = tokio::time::timeout(Duration::from_secs(3), async {
        let mut got = Vec::new();
        for _ in 0..6 {
            got.push(rx.recv().await.unwrap().data["seq"].as_u64().unwrap());
        }
        got
    })
    .await
    .unwrap();
    assert_eq!(got, [1, 4, 7, 10, 13, 16]);
    assert_eq!(job.await.unwrap().unwrap(), 1);
    assert_eq!(f.filtered_counter.load(Relaxed), 11);
    for i in 0..17 {
        assert_eq!(lossy.try_recv().unwrap().data["seq"], i);
    }
}

#[tokio::test]
async fn routing_snapshot_survives_subscription_changes_during_backpressure() {
    let bus = StreamBus::new();
    let tx = bus.get_or_create("s");
    let mut subs: Vec<_> = (0..10)
        .map(|i| bus.subscribe_filtered_with_capacity("s", filtered(eq(json!(i))), 1))
        .collect();
    let mut first = subs.remove(0);
    let rows = (0..3).map(|i| row(i, json!({"dev":0}))).collect();
    let publisher = tx.clone();
    let job = tokio::spawn(async move { publisher.send_batch(rows).await });
    tokio::time::timeout(Duration::from_secs(3), async {
        assert_eq!(first.recv().await.unwrap().data["seq"], 0);
        let mut late = bus.subscribe_filtered_with_capacity("s", filtered(eq(json!(0))), 1);
        assert_eq!(first.recv().await.unwrap().data["seq"], 1);
        assert_eq!(first.recv().await.unwrap().data["seq"], 2);
        assert_eq!(job.await.unwrap().unwrap(), 10);
        assert!(late.try_recv().is_err());
        drop(first);
        tx.send_batch(vec![row(3, json!({"dev":0}))]).await.unwrap();
        assert_eq!(drain(&mut late), [3]);
        tx.try_send(row(4, json!({"dev":0}))).unwrap();
        assert!(matches!(
            tx.try_send(row(5, json!({"dev":0}))),
            Err(PublishError::Full)
        ));
        assert_eq!(drain(&mut late), [4]);
        assert!(subs.iter_mut().all(|rx| rx.try_recv().is_err()));
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn single_closure_after_commit_accounts_for_the_unsent_suffix() {
    let bus = StreamBus::new();
    let rx = bus.subscribe_with_capacity("s", 1);
    let tx = bus.get_or_create("s");
    let job = tokio::spawn(async move {
        tx.send_batch((0..6).map(|i| row(i, json!({}))).collect())
            .await
    });
    tokio::task::yield_now().await;
    tokio::time::timeout(Duration::from_secs(3), async {
        while rx.is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    drop(rx);
    assert_eq!(job.await.unwrap().unwrap(), 0);
    assert_eq!(bus.undelivered_after_commit(), 5);
}

#[tokio::test]
async fn chunks_skip_empty_matches_and_move_sparse_final_rows() {
    for count in [1, 2, 8] {
        let bus = StreamBus::new();
        let tx = bus.get_or_create("s");
        let mut subs: Vec<_> = (0..count)
            .map(|i| bus.subscribe_filtered("s", filtered(eq(json!(i)))))
            .collect();
        let rows = (0..1100)
            .map(|i| {
                let dev = if i < 512 { 99 } else { i % 10 };
                row(i, json!({"dev": dev}))
            })
            .collect();
        assert_eq!(tx.send_batch(rows).await.unwrap(), count);
        for (i, rx) in subs.iter_mut().enumerate() {
            let expected: Vec<_> = (512..1100).filter(|j| j % 10 == i as u64).collect();
            assert_eq!(drain(rx), expected);
        }
    }
}
