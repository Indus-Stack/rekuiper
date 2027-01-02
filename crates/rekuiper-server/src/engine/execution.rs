//! Opt-in, process-bounded execution for backlogged, pure SQL projections.
//! The rule task owns admission, ordering, counters and every sink effect.
use super::dlq::{DlqRouter, OnErrorPolicy};
use super::runtime::{check_record_error, handle_runtime_error, is_rule_running};
use super::sinks::enqueue_sink_record;
use parking_lot::RwLock;
use rekuiper_core::model::{DlqStage, RuleStatus, StreamRecord};
use rekuiper_core::{RuleCounters, StreamReceiver};
use rekuiper_sql::{Evaluator, Expr, RuleState, SelectStmt};
use serde_json::Value;
use std::collections::HashMap;
use std::sync::{Arc, OnceLock};
use std::time::Instant;
use tokio::sync::{mpsc, Semaphore};

const MAX_LANES: usize = 4;
const ROWS_PER_LANE: usize = 256;
const MIN_ROWS: usize = 128;
const MAX_ROW_BYTES: usize = 4096;

struct Budget {
    cpus: usize,
    lanes: usize,
    serial: bool,
    helpers: Arc<Semaphore>,
}

impl Budget {
    fn new(available: usize, cap: usize, serial: bool) -> Self {
        let cpus = available.min(cap).max(1);
        // Leave a CPU for ingestion and sinks on larger deployments.
        let lanes = if serial {
            1
        } else {
            (cpus - usize::from(cpus > 2)).min(MAX_LANES)
        };
        Self {
            cpus,
            lanes,
            serial,
            helpers: Arc::new(Semaphore::new(lanes - 1)),
        }
    }
}

fn budget() -> &'static Budget {
    static PROCESS: OnceLock<Budget> = OnceLock::new();
    PROCESS.get_or_init(|| {
        let available = std::thread::available_parallelism().map_or(1, usize::from);
        let cap = std::env::var("REKUIPER_MAX_CPUS").map_or(available, |v| v.parse().unwrap_or(1));
        let serial = std::env::var("REKUIPER_EXECUTION_MODE").is_ok_and(|v| v != "auto");
        Budget::new(available, cap, serial)
    })
}

#[derive(Debug, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Plan {
    #[serde(skip)]
    helpers: Arc<Semaphore>,
    mode: &'static str,
    cpu_budget: usize,
    requested_lanes: Option<u64>,
    pub(crate) max_lanes: usize,
    reason: &'static str,
    ordering: &'static str,
    max_batch_rows: usize,
    max_estimated_input_bytes: usize,
}

pub(crate) fn status(counters: &RuleCounters, running: bool) -> Option<Value> {
    let stats = counters.execution.read();
    let mut info = stats.plan.clone()?;
    let (age, lanes, rows) = stats
        .active
        .filter(|_| running)
        .map_or((0, usize::from(running), 0), |(start, lanes, rows)| {
            (start.elapsed().as_micros() as u64, lanes, rows)
        });
    info["effectiveLanes"] = lanes.into();
    info["peakLanes"] = stats.peak_lanes.max(1).into();
    info["parallelBatches"] = stats.parallel_batches.into();
    info["inFlightRows"] = rows.into();
    info["batchAgeMicros"] = age.into();
    Some(info)
}

type Options = HashMap<String, Value>;

pub(crate) fn validate(opts: &Options) -> Result<(), String> {
    if let Some(mode) = opts.get("executionMode") {
        if !matches!(mode.as_str(), Some("auto" | "serial")) {
            return Err("executionMode must be auto or serial".into());
        }
        if mode == "auto"
            && opts
                .get("concurrency")
                .is_some_and(|v| v.as_u64().unwrap_or(0) == 0)
        {
            return Err("auto execution requires positive integer concurrency".into());
        }
    }
    Ok(())
}

pub(crate) fn plan(stmt: &SelectStmt, opts: Option<&Options>) -> Plan {
    let workers = tokio::runtime::Handle::try_current().map_or(1, |h| h.metrics().num_workers());
    decide(stmt, opts, budget(), workers)
}

fn decide(stmt: &SelectStmt, opts: Option<&Options>, budget: &Budget, workers: usize) -> Plan {
    let requested = opts
        .and_then(|o| o.get("concurrency"))
        .and_then(Value::as_u64);
    let automatic = opts
        .and_then(|o| o.get("executionMode"))
        .and_then(Value::as_str)
        == Some("auto");
    let width = budget.lanes.min(workers).min(
        requested
            .and_then(|n| usize::try_from(n).ok())
            .unwrap_or(MAX_LANES),
    );
    let reason = if !automatic {
        "serial"
    } else if budget.serial {
        "process_serial"
    } else if width <= 1 {
        "lane_limit"
    } else if opts.is_some_and(|o| {
        validate(o).is_err()
            || ["checkpointInterval", "isEventTime", "enableRuleTracer"]
                .iter()
                .any(|k| {
                    o.get(*k)
                        .is_some_and(|v| v.as_bool() != Some(false) && v.as_u64() != Some(0))
                })
    }) || OnErrorPolicy::from_options(opts) == OnErrorPolicy::Halt
    {
        "ordered_effects"
    } else if let Some(cost) = cost(stmt) {
        if cost < 12 {
            "light_projection"
        } else {
            "ready_batches"
        }
    } else {
        "unsupported_plan"
    };
    let max_lanes = if reason == "ready_batches" { width } else { 1 };
    let rows = if max_lanes > 1 {
        max_lanes * ROWS_PER_LANE
    } else {
        0
    };
    Plan {
        helpers: budget.helpers.clone(),
        mode: if automatic { "auto" } else { "serial" },
        cpu_budget: budget.cpus,
        requested_lanes: requested,
        max_lanes,
        reason,
        ordering: "input",
        max_batch_rows: rows,
        max_estimated_input_bytes: rows * MAX_ROW_BYTES,
    }
}

// A closed allowlist. Never infer purity from an unrecognized function or a
// partial traversal of the statement. Even an analytic inside a filter matters.
fn cost(stmt: &SelectStmt) -> Option<usize> {
    fn expr(e: &Expr) -> Option<usize> {
        match e {
            Expr::Identifier(_)
            | Expr::Literal(Value::Number(_) | Value::Bool(_) | Value::Null) => Some(0),
            Expr::UnaryOp { expr: inner, .. } => Some(1 + expr(inner)?),
            Expr::BinaryOp { left, right, op }
                if !matches!(op, rekuiper_sql::BinaryOperator::Like) =>
            {
                Some(1 + expr(left)? + expr(right)?)
            }
            _ => None,
        }
    }
    if !stmt.joins.is_empty()
        || stmt.window.is_some()
        || !stmt.group_by.is_empty()
        || stmt.window_filter.is_some()
        || stmt.window_trigger_condition.is_some()
        || stmt.window_partition_by.is_some()
        || stmt.having.is_some()
        || !stmt.order_by.is_empty()
        || stmt.limit.is_some()
        || stmt.set_op.is_some()
        || stmt.fields.len() > 16
        || Evaluator::select_field_names(stmt)
            .iter()
            .any(|s| s.len() > 128)
    {
        return None;
    }
    stmt.fields
        .iter()
        .chain(&stmt.where_clause)
        .try_fold(0, |n, e| Some(n + expr(e)?))
}

// Bound the additional inputs held outside the channel. Only scalar, flat
// rows are staged. Large payloads and custom metadata run inline.
fn fits(row: &StreamRecord) -> bool {
    let mut bytes = 256 + row.data.capacity().saturating_mul(128);
    if let Some(m) = &row.meta {
        if m.custom.is_some() {
            return false;
        }
        bytes += m.topic.as_ref().map_or(0, |s| s.len()) + m.source.as_ref().map_or(0, |s| s.len());
    }
    if bytes > MAX_ROW_BYTES {
        return false;
    }
    for (k, v) in row.data.iter() {
        bytes += k.capacity();
        match v {
            Value::Number(_) | Value::Bool(_) | Value::Null => (),
            Value::String(s) if s.capacity() <= 128 => bytes += s.capacity(),
            _ => return false,
        }
        if bytes > MAX_ROW_BYTES {
            return false;
        }
    }
    true
}

struct Projection {
    stmt: SelectStmt,
    names: Vec<String>,
    state: RuleState,
    prefiltered: bool,
}

enum Outcome {
    Emit(StreamRecord),
    Filtered,
    Error(StreamRecord, DlqStage, String),
}

impl Projection {
    fn evaluate(&self, row: StreamRecord) -> Outcome {
        if let Some(error) = check_record_error(&row.data) {
            return Outcome::Error(row, DlqStage::CodecDecode, error);
        }
        let result = if self.prefiltered {
            Evaluator::eval_select_stateful_with_names_shared(
                &self.stmt,
                &self.names,
                &row.data,
                &self.state,
            )
        } else {
            Evaluator::eval_select_stateless_fast_shared(
                &self.stmt,
                &self.names,
                false,
                &row.data,
                &self.state,
            )
        };
        match result {
            Ok(Some(data)) => Outcome::Emit(StreamRecord::with_timestamp_and_meta(
                data,
                row.timestamp,
                row.meta,
            )),
            Ok(None) => Outcome::Filtered,
            Err(e) => Outcome::Error(row, DlqStage::SqlEval, e),
        }
    }

    fn range(&self, rows: Vec<StreamRecord>) -> Vec<Outcome> {
        rows.into_iter().map(|row| self.evaluate(row)).collect()
    }
}

struct Owner {
    counters: Arc<RuleCounters>,
    sink: mpsc::Sender<StreamRecord>,
    send_error: bool,
    dlq: DlqRouter,
}

impl Owner {
    async fn commit(&self, outcome: Outcome) -> bool {
        self.counters.inc_source(1);
        match outcome {
            Outcome::Emit(row) => {
                return enqueue_sink_record(&self.counters, &self.sink, row).await
            }
            Outcome::Filtered => {
                self.counters
                    .filtered
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
            Outcome::Error(row, stage, err) => {
                handle_runtime_error(
                    &self.counters,
                    &self.dlq.rule_id,
                    self.send_error,
                    &self.sink,
                    err,
                    Some(stage),
                    Some(&row.data),
                    Some(&self.dlq),
                )
                .await;
                if self.dlq.on_error == OnErrorPolicy::Halt {
                    return false;
                }
            }
        }
        true
    }
}

struct Active<'a>(&'a RuleCounters);
impl Drop for Active<'_> {
    fn drop(&mut self) {
        let mut stats = self.0.execution.write();
        stats.active = None;
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn run(
    plan: Plan,
    counters: Arc<RuleCounters>,
    running: Arc<RwLock<RuleStatus>>,
    stmt: SelectStmt,
    mut rx: StreamReceiver,
    sink: mpsc::Sender<StreamRecord>,
    send_error: bool,
    dlq: DlqRouter,
    prefiltered: bool,
) {
    let projection = Arc::new(Projection {
        names: Evaluator::select_field_names(&stmt),
        stmt,
        state: RuleState::default(),
        prefiltered,
    });
    let owner = Owner {
        counters,
        sink,
        send_error,
        dlq,
    };
    let mut pending = None;
    loop {
        let first = match pending.take() {
            Some(row) => row,
            None => match rx.recv().await {
                Some(row) => row,
                None => break,
            },
        };
        if !is_rule_running(&running) {
            break;
        }
        let free = plan.helpers.available_permits();
        let width = plan.max_lanes.min(free + 1).min((rx.len() + 1) / MIN_ROWS);
        let permits = if width > 1 && fits(&first) && owner.sink.capacity() >= MIN_ROWS {
            plan.helpers
                .clone()
                .try_acquire_many_owned((width - 1) as u32)
                .ok()
        } else {
            None
        };
        let Some(permits) = permits else {
            // No new queue or wait for a batch when input is sparse.
            if !owner.commit(projection.evaluate(first)).await {
                break;
            }
            continue;
        };
        // A permit stays with the batch until the sink accepts its last row.
        // A cancelled owner cannot free the CPU budget of a running helper.
        let permits = Arc::new(permits);
        let start = Instant::now();
        let limit = (width * ROWS_PER_LANE).min(rx.len() + 1);
        let mut batch = Vec::with_capacity(limit);
        batch.push(first);
        while batch.len() < limit {
            let Ok(row) = rx.try_recv() else { break };
            if !fits(&row) {
                pending = Some(row);
                break;
            }
            batch.push(row);
        }
        let len = batch.len();
        let lanes = width.min((len / MIN_ROWS).max(1));
        let chunk = len.div_ceil(lanes);
        {
            let mut stats = owner.counters.execution.write();
            stats.peak_lanes = stats.peak_lanes.max(lanes);
            stats.active = Some((start, lanes, len));
            if lanes > 1 {
                stats.parallel_batches += 1;
            }
        }
        let _active = Active(&owner.counters);
        let mut tasks = tokio::task::JoinSet::new();
        for i in (1..lanes).rev() {
            let rows = batch.split_off(i * chunk);
            let p = projection.clone();
            let lease = permits.clone();
            tasks.spawn_blocking(move || {
                let _lease = lease;
                (i, p.range(rows))
            });
        }
        // The owner computes the first contiguous range. Keep at most one
        // batch in flight and commit only in source order, including errors.
        let mut ranges = vec![(0, projection.range(batch))];
        while let Some(result) = tasks.join_next().await {
            match result {
                Ok(range) => ranges.push(range),
                Err(err) => {
                    owner.counters.record_exception(&err.to_string());
                    let mut status = running.write();
                    status.status = "error".into();
                    status.message = err.to_string();
                    return;
                }
            }
        }
        ranges.sort_unstable_by_key(|r| r.0);
        if !is_rule_running(&running) {
            return;
        }
        for (_, range) in ranges {
            for outcome in range {
                if !owner.commit(outcome).await {
                    return;
                }
            }
        }
        owner
            .counters
            .op_latency
            .observe_batch(start.elapsed().as_micros() as u64, len as u64);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rekuiper_sql::Parser;
    use serde_json::json;
    use std::sync::atomic::Ordering::Relaxed;
    use tokio::time::{timeout, Duration};

    const SQL: &str =
        "SELECT seq, (v+1)*(v+2)+(v+3)*(v+4)+(v+5)*(v+6)+(v+7)*(v+8) AS score FROM s WHERE v > 0";

    fn stmt() -> SelectStmt {
        Parser::new(SQL).parse_select().unwrap()
    }
    fn auto() -> Options {
        HashMap::from([("executionMode".into(), json!("auto"))])
    }

    #[test]
    fn eligibility_respects_opt_in_and_all_caps() {
        let budget = Budget::new(64, 4, false);
        let mut options = Options::from([("concurrency".into(), json!(7))]);
        let stmt = stmt();
        assert_eq!(decide(&stmt, Some(&options), &budget, 8).max_lanes, 1);
        options.extend(auto());
        for (available, cap, serial, workers, expected) in [
            (1, 8, false, 8, 1),
            (8, 1, false, 8, 1),
            (8, 8, true, 8, 1),
            (8, 8, false, 1, 1),
            (4, 8, false, 8, 3),
            (8, 8, false, 2, 2),
            (8, 8, false, 8, 4),
        ] {
            assert_eq!(
                decide(
                    &stmt,
                    Some(&options),
                    &Budget::new(available, cap, serial),
                    workers
                )
                .max_lanes,
                expected
            );
        }
        options.insert("concurrency".into(), json!(2));
        assert_eq!(decide(&stmt, Some(&options), &budget, 8).max_lanes, 2);
        options.insert("concurrency".into(), json!(0));
        assert!(validate(&options).is_err());
        options.insert("executionMode".into(), json!("bogus"));
        assert!(validate(&options).is_err());
        for (name, value) in [
            ("onError", json!("halt")),
            ("checkpointInterval", json!(10)),
            ("isEventTime", json!(true)),
        ] {
            let mut options = auto();
            options.insert(name.into(), value);
            assert_eq!(decide(&stmt, Some(&options), &budget, 8).max_lanes, 1);
        }
    }

    #[test]
    fn simple_expensive_expressions_only() {
        let budget = Budget::new(4, 4, false);
        for sql in [
            "SELECT * FROM s",
            "SELECT v + 1 FROM s",
            &SQL.replace("v > 0", "rand() > 0"),
            &SQL.replace("v+1", "my_udf(v)+1"),
            &SQL.replace("v+1", "acc_sum(v)+1"),
        ] {
            let stmt = Parser::new(sql).parse_select().unwrap();
            assert_eq!(decide(&stmt, Some(&auto()), &budget, 4).max_lanes, 1);
        }
        let mut stmt = stmt();
        stmt.group_by.push(Expr::Identifier("seq".into()));
        assert_eq!(decide(&stmt, Some(&auto()), &budget, 4).max_lanes, 1);
    }

    fn setup(
        budget: &Budget,
        capacity: usize,
    ) -> (
        tokio::task::JoinHandle<()>,
        Arc<RuleCounters>,
        StreamReceiver,
    ) {
        let (tx, rx) = mpsc::channel(1500);
        for i in 0..1500 {
            let mut fields = HashMap::from([
                ("seq".to_string(), json!(i)),
                ("v".to_string(), json!(i % 3)),
            ]);
            if i == 800 {
                fields.insert("error".into(), json!("bad row"));
            }
            if i == 860 {
                fields.insert("other".into(), json!("x".repeat(50_000)));
            }
            let mut rec = StreamRecord::new(fields);
            rec.timestamp = i;
            tx.try_send(rec).unwrap();
        }
        drop(tx);
        let (sink, out) = mpsc::channel(capacity);
        let counters = Arc::new(RuleCounters::default());
        let dlq = DlqRouter {
            rule_id: "rule".into(),
            on_error: OnErrorPolicy::Drop,
            include_raw_payload: false,
            capacity: 10,
            counters: counters.clone(),
            buffer: Default::default(),
            external_sink: None,
            rule_manager: None,
        };
        let status = Arc::new(RwLock::new(RuleStatus {
            status: "running".into(),
            ..Default::default()
        }));
        let plan = decide(&stmt(), Some(&auto()), budget, 4);
        counters.execution.write().plan = Some(json!(&plan));
        let job = tokio::spawn(run(
            plan,
            counters.clone(),
            status,
            stmt(),
            rx,
            sink,
            true,
            dlq,
            false,
        ));
        (job, counters, out)
    }

    #[tokio::test]
    async fn sparse_input_does_not_wait_to_fill_a_batch() {
        let budget = Budget::new(4, 4, false);
        let (tx, rx) = mpsc::channel(256);
        let (sink, mut out) = mpsc::channel(256);
        let counters = Arc::new(RuleCounters::default());
        let dlq = DlqRouter {
            rule_id: "sparse".into(),
            on_error: OnErrorPolicy::Drop,
            include_raw_payload: false,
            capacity: 10,
            counters: counters.clone(),
            buffer: Default::default(),
            external_sink: None,
            rule_manager: None,
        };
        let running = Arc::new(RwLock::new(RuleStatus {
            status: "running".into(),
            ..Default::default()
        }));
        let plan = decide(&stmt(), Some(&auto()), &budget, 4);
        let job = tokio::spawn(run(
            plan,
            counters.clone(),
            running,
            stmt(),
            rx,
            sink,
            true,
            dlq,
            false,
        ));
        tx.try_send(StreamRecord::new(HashMap::from([
            ("seq".into(), json!(42)),
            ("v".into(), json!(2)),
        ])))
        .unwrap();
        let row = timeout(Duration::from_secs(3), out.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.data["seq"], 42);
        assert_eq!(counters.execution.read().parallel_batches, 0);
        drop(tx);
        job.await.unwrap();
    }

    #[tokio::test]
    async fn ordered_filter_errors_and_large_rows() {
        let budget = Budget::new(4, 4, false);
        let (job, counters, mut out) = setup(&budget, 1500);
        timeout(Duration::from_secs(10), job)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(counters.execution.read().peak_lanes, 3);
        assert!(counters.execution.read().active.is_none());
        assert_eq!(counters.source_in.load(Relaxed), 1500);
        assert_eq!(counters.filtered.load(Relaxed), 500);
        assert_eq!(counters.exceptions.load(Relaxed), 1);
        assert_eq!(counters.enqueued.load(Relaxed), 1000);
        for i in (0..1500).filter(|i| i % 3 != 0) {
            let row = out.try_recv().unwrap();
            if i == 800 {
                assert_eq!(row.data["error"], "bad row");
            } else {
                assert_eq!(row.timestamp, i);
                assert_eq!(row.data["seq"], i);
            }
        }
        assert!(out.try_recv().is_err());
    }

    #[tokio::test]
    async fn slow_sink_bounds_all_rules_and_cancellation_returns_permits() {
        let budget = Budget::new(4, 4, false);
        let (job, counters, out) = setup(&budget, 128);
        timeout(Duration::from_secs(10), async {
            while out.len() < 128 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(budget.helpers.available_permits(), 0);
        let live = status(&counters, true).unwrap();
        assert_eq!(live["maxLanes"], 3);
        assert_eq!(live["effectiveLanes"], 3);
        assert_eq!(live["inFlightRows"], 768);
        assert_eq!(live["ordering"], "input");
        assert!(counters.execution.read().active.unwrap().2 <= 3 * ROWS_PER_LANE);
        let (other, second, _rx) = setup(&budget, 1500);
        timeout(Duration::from_secs(10), other)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(second.execution.read().parallel_batches, 0);
        job.abort();
        assert!(job.await.unwrap_err().is_cancelled());
        assert_eq!(budget.helpers.available_permits(), 2);
        assert!(counters.execution.read().active.is_none());
        assert_eq!(out.len(), 128);
        let stopped = status(&counters, false).unwrap();
        assert_eq!(stopped["effectiveLanes"], 0);
        assert_eq!(stopped["inFlightRows"], 0);
    }
}
