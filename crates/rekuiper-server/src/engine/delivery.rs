//! Delivery settings used by validation, explain and the running SQL worker.
use super::retry::{RetryPolicy, SeededJitter};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::time::Duration;

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Budget {
    pub max_attempts: u32,
    pub deadline_ms: u64,
    pub attempt_timeout_ms: u64,
    #[serde(default = "initial")]
    pub initial_backoff_ms: u64,
    #[serde(default = "maximum")]
    pub max_backoff_ms: u64,
    #[serde(default = "ratio")]
    pub jitter_ratio: f64,
}
fn initial() -> u64 {
    100
}
fn maximum() -> u64 {
    10_000
}
fn ratio() -> f64 {
    0.25
}
impl Budget {
    pub fn parse(v: &Value) -> Result<Self, String> {
        let b: Self = serde_json::from_value(v.clone()).map_err(|e| format!("retryPolicy: {e}"))?;
        if !(1..=1000).contains(&b.max_attempts)
            || !(1..=86400000).contains(&b.deadline_ms)
            || !(1..=b.deadline_ms).contains(&b.attempt_timeout_ms)
            || b.initial_backoff_ms > b.max_backoff_ms
            || b.max_backoff_ms > 86400000
            || !(0.0..=1.0).contains(&b.jitter_ratio)
        {
            return Err("invalid retryPolicy bounds, timeout, attempts or jitter".into());
        }
        Ok(b)
    }
    pub fn delay(&self, n: u32, hint: Option<Duration>) -> Duration {
        use std::hash::{BuildHasher, RandomState};
        let mut jitter = SeededJitter::new(RandomState::new().hash_one(()));
        let config = RetryPolicy {
            initial_backoff: Duration::from_millis(self.initial_backoff_ms),
            max_backoff: Duration::from_millis(self.max_backoff_ms),
            jitter_ratio: self.jitter_ratio,
            ..Default::default()
        };
        config
            .next_delay(n, None, &mut jitter)
            .max(hint.unwrap_or_default())
    }
}

pub(crate) fn validate(kind: &str, opts: &Value) -> Result<(), String> {
    if let Some(policy) = opts.get("retryPolicy") {
        Budget::parse(policy)?;
    }
    if let Some(ms) = opts.get("confirmTimeoutMs") {
        if kind != "mqtt"
            || !matches!(opts["qos"].as_u64(), Some(1 | 2))
            || !matches!(ms.as_u64(), Some(1..=86400000))
        {
            return Err(
                "confirmTimeoutMs requires MQTT qos 1 or 2 and a positive timeout up to one day"
                    .into(),
            );
        }
    }
    if kind == "mqtt" {
        if opts
            .get("qos")
            .is_some_and(|q| !matches!(q.as_u64(), Some(0..=2)))
        {
            return Err("invalid MQTT qos".into());
        }
        if opts["cleanSession"] == false
            && opts
                .get("clientId")
                .or_else(|| opts.get("clientid"))
                .and_then(Value::as_str)
                .is_none_or(|v| v.trim().is_empty())
        {
            return Err("persistent MQTT sessions require a stable clientId".into());
        }
    }
    for field in ["maxCacheBytes", "maxCacheAgeMs", "cacheFullPolicy"] {
        if let Some(v) = opts.get(field) {
            if opts["enableCache"] != true {
                return Err(format!("{field} requires enableCache"));
            }
            if field == "cacheFullPolicy" {
                if !matches!(v.as_str(), Some("dropOldest" | "dropNewest")) {
                    return Err("invalid cacheFullPolicy".into());
                }
            } else if v.as_u64().unwrap_or(0) == 0 {
                return Err(format!("{field} must be a positive integer"));
            }
        }
    }
    Ok(())
}

pub(crate) fn branch_capacity(
    options: Option<&HashMap<String, Value>>,
) -> Result<Option<usize>, String> {
    if options.is_some_and(|o| o.contains_key("branchQueueSize"))
        && rekuiper_sql::planning::is_durable_options(options)
    {
        return Err(
            "branchQueueSize drops new events on overflow and conflicts with durable delivery"
                .into(),
        );
    }
    options
        .and_then(|v| v.get("branchQueueSize"))
        .map(|v| match v.as_u64() {
            Some(n @ 1..=65536) => Ok(n as usize),
            _ => Err("branchQueueSize must be between 1 and 65536".into()),
        })
        .transpose()
}

pub(crate) fn explain(
    actions: &[HashMap<String, Value>],
    options: Option<&HashMap<String, Value>>,
) -> Value {
    let isolated = branch_capacity(options)
        .ok()
        .flatten()
        .filter(|_| super::actions_to_typed_maps(actions).len() > 1);
    let mut destinations = Vec::new();
    let mut weakest = None;
    for a in actions {
        for (kind, opts) in a {
            if matches!(kind.as_str(), "disable" | "disabled") || super::is_action_disabled(a, opts)
            {
                continue;
            }
            let (rank, ack) = match kind.as_str() {
                "mqtt" if opts.get("confirmTimeoutMs").is_some() => (
                    2,
                    if opts["qos"] == 2 {
                        "pubcomp"
                    } else {
                        "puback"
                    },
                ),
                "mqtt" => (0, "client_queue"),
                "memory" => (0, "memory_admission"),
                "file" => (0, "buffered_write"),
                "rest" | "http" => (2, "http_success"),
                "rabbitmq" | "amqp" => (2, "publisher_confirm"),
                _ => (0, "connector_return"),
            };
            let common = super::sinks::parse_common_opts(opts, false, false);
            let batched = !matches!(kind.as_str(), "memory" | "log" | "nop" | "sql" | "edgex")
                && (common.batch_size > 0 || common.linger_interval > 0);
            let boundary = if batched { "batch_buffer" } else { ack };
            let rank = if batched { 0 } else { rank };
            if weakest.is_none_or(|(r, _, _)| rank < r) {
                weakest = Some((rank, destinations.len(), boundary));
            }
            destinations.push(json!({"type":kind,"success":ack,"returnBoundary":boundary,"cacheOnFailure":opts["enableCache"]==true,
                "durableAcceptance":false,"remoteProcessingConfirmed":false}));
        }
    }
    json!({"upstreamCompletion":"rule_queue_admission","branches":destinations,
        "fanOut":if isolated.is_some(){"bounded_independent_admission"}else{"ordered_all_actions"},
        "branchQueueSize":isolated,"fullPolicy":isolated.map(|_|"dropNewest"),
        "weakestBranch":weakest.map(|(_,i,_)|i),
        "weakestBoundary":if isolated.is_some(){Some("branch_queue_admission")}else{weakest.map(|(_,_,v)|v)}})
}

type Branch = (
    tokio::sync::mpsc::Sender<rekuiper_core::model::StreamRecord>,
    std::sync::Arc<rekuiper_core::DeliveryStats>,
);

/// Opt-in lossy fan-out. A slow or failed branch cannot hold another
/// destination hostage. The rule counter records all-branch admission only.
pub(super) async fn dispatch(
    mut rx: tokio::sync::mpsc::Receiver<rekuiper_core::model::StreamRecord>,
    branches: Vec<Branch>,
    mut tasks: tokio::task::JoinSet<()>,
    counters: std::sync::Arc<rekuiper_core::RuleCounters>,
) {
    use std::sync::atomic::Ordering::Relaxed;
    while let Some(record) = rx.recv().await {
        let rows = record
            .data
            .get(super::BATCH_ROWS_KEY)
            .and_then(Value::as_array)
            .map_or(1, |v| v.len() as u64);
        let mut all = true;
        for (tx, stats) in &branches {
            stats.branch_queued.fetch_add(1, Relaxed);
            if tx.try_send(record.clone()).is_err() {
                stats.branch_queued.fetch_sub(1, Relaxed);
                stats.branch_dropped.fetch_add(rows, Relaxed);
                counters.dropped.fetch_add(rows, Relaxed);
                all = false;
            }
        }
        if all {
            counters.sink_out.fetch_add(rows, Relaxed);
        } else {
            counters.sink_failed.fetch_add(rows, Relaxed);
        }
    }
    drop(branches);
    while let Some(result) = tasks.join_next().await {
        if let Err(e) = result {
            counters.inc_exceptions(1);
            tracing::warn!("isolated delivery worker stopped: {e}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::sinks::{prepare_actions, send_action, ActionRuntime, SinkContext};
    use rekuiper_core::{model::StreamRecord, DeliveryStats, RuleCounters, RuleManager, StreamBus};
    use std::sync::{atomic::Ordering::Relaxed, Arc};
    use tokio::sync::mpsc;

    #[test]
    fn protocol_confirmation_does_not_promote_weak_branches() {
        let actions = vec![
            HashMap::from([("mqtt".into(), json!({"qos":2,"confirmTimeoutMs":500}))]),
            HashMap::from([("memory".into(), json!({}))]),
        ];
        let report = explain(&actions, None);
        let buffered = explain(
            &[HashMap::from([(
                "mqtt".into(),
                json!({"qos":1,"confirmTimeoutMs":500,"batchSize":"10"}),
            )])],
            None,
        );
        assert_eq!(buffered["weakestBoundary"], "batch_buffer");
        assert_eq!(buffered["branches"][0]["success"], "puback");
        let opts = HashMap::from([
            ("branchQueueSize".into(), json!(2)),
            ("checkpointEnabled".into(), json!(true)),
        ]);
        assert!(branch_capacity(Some(&opts)).is_err());
        assert_eq!(report["branches"][0]["durableAcceptance"], false);
        assert_eq!(report["weakestBoundary"], "memory_admission");
        assert_eq!(report["branches"][0]["success"], "pubcomp");
        assert_eq!(report["branches"][0]["remoteProcessingConfirmed"], false);
        assert!(validate("mqtt", &json!({"qos":0,"confirmTimeoutMs":200})).is_err());
        assert!(validate("mqtt", &json!({"cleanSession":false})).is_err());
        assert!(validate("rest", &json!({"retryPolicy":{"maxAttempts":0}})).is_err());
        assert!(validate("rest", &json!({"maxCacheAgeMs":10})).is_err());
    }

    #[tokio::test]
    async fn stalled_and_closed_destinations_do_not_block_healthy_branch() {
        let (tx, rx) = mpsc::channel(8);
        let (slow, _slow_rx) = mpsc::channel(1);
        let (fast, mut healthy) = mpsc::channel(8);
        let (dead, dead_rx) = mpsc::channel(1);
        drop(dead_rx);
        let stats = Arc::new(RuleCounters::default());
        let dropped = Arc::new(DeliveryStats::default());
        let closed = Arc::new(DeliveryStats::default());
        for seq in 0..8 {
            tx.send(StreamRecord::new(HashMap::from([(
                "seq".to_owned(),
                json!(seq),
            )])))
            .await
            .unwrap();
        }
        drop(tx);
        dispatch(
            rx,
            vec![
                (slow, dropped.clone()),
                (fast, Arc::default()),
                (dead, closed.clone()),
            ],
            tokio::task::JoinSet::new(),
            stats.clone(),
        )
        .await;
        for seq in 0..8 {
            assert_eq!(healthy.recv().await.unwrap().data["seq"], seq);
        }
        assert_eq!(dropped.branch_dropped.load(Relaxed), 7);
        assert_eq!(closed.branch_dropped.load(Relaxed), 8);
        assert_eq!(stats.sink_out.load(Relaxed), 0);
        assert_eq!(stats.sink_failed.load(Relaxed), 8);
    }

    async fn try_http(codes: Vec<u16>, max: u32, deadline_ms: u64) -> (bool, u64, u64) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listen = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/", listen.local_addr().unwrap());
        let target = tokio::spawn(async move {
            for code in codes {
                let (mut socket, _) = listen.accept().await.unwrap();
                let mut buf = [0; 4096];
                assert!(socket.read(&mut buf).await.unwrap() > 0);
                let hint = if code == 429 {
                    "Retry-After: 1\r\n"
                } else {
                    ""
                };
                let response = format!(
                    "HTTP/1.1 {code} test\r\n{hint}Content-Length: 0\r\nConnection: close\r\n\r\n"
                );
                socket.write_all(response.as_bytes()).await.unwrap();
            }
        });
        let actions = vec![HashMap::from([(
            "rest".into(),
            json!({"url":url,"method":"POST"}),
        )])];
        let mut prepared = prepare_actions(&actions, "retry", &Arc::default(), None);
        let mut rt = ActionRuntime::new(prepared.remove(0), None);
        rt.budget = Some(Budget {
            max_attempts: max,
            deadline_ms,
            attempt_timeout_ms: deadline_ms.min(1000),
            initial_backoff_ms: 5,
            max_backoff_ms: 10,
            jitter_ratio: 0.0,
        });
        let bus = StreamBus::new();
        let manager = RuleManager::new(bus.clone());
        let http = reqwest::Client::builder().no_proxy().build().unwrap();
        let ctx = SinkContext {
            rule_id: "retry",
            rule_mgr: &manager,
            stream_bus: &bus,
            http_client: &http,
            enable_private_net: true,
            dlq_router: None,
        };
        let row = StreamRecord::new(HashMap::from([("seq".to_owned(), json!(1))]));
        let success = send_action(&mut rt, &row, None, &ctx, &mut HashMap::new())
            .await
            .is_ok();
        tokio::time::timeout(Duration::from_secs(2), target)
            .await
            .unwrap()
            .unwrap();
        (
            success,
            rt.stats.retried.load(Relaxed),
            rt.stats.exhausted.load(Relaxed),
        )
    }

    #[tokio::test]
    async fn retries_obey_status_deadline_and_retry_after() {
        assert_eq!(try_http(vec![400], 3, 3000).await, (false, 0, 0));
        assert_eq!(try_http(vec![503, 503], 2, 3000).await, (false, 1, 1));
        assert_eq!(try_http(vec![429], 3, 500).await, (false, 0, 1));
        let now = std::time::Instant::now();
        assert_eq!(try_http(vec![429, 503, 200], 3, 3000).await, (true, 2, 0));
        assert!(now.elapsed() >= Duration::from_secs(1));
    }
}
