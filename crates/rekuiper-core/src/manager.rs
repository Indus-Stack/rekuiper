use crate::kv::KvStore;
use crate::model::{
    DlqEnvelope, DlqStage, DlqStats, RuleDefinition, RuleStatus, SchemaDefinition,
    StreamDefinition, TableDefinition,
};
use crate::runtime::StreamBus;
use anyhow::{bail, Result};
use parking_lot::RwLock;
use serde_json::Value;
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex as AsyncMutex;
use tokio::task::JoinHandle;

/// Rule IDs are persisted, routed, and displayed in the management console.
/// Keep new IDs to a small, predictable ASCII alphabet at every write path.
pub fn validate_rule_id(id: &str) -> Result<()> {
    if id.is_empty()
        || id.len() > 128
        || id.contains("..")
        || !id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
    {
        bail!("rule id must be 1-128 ASCII letters, digits, '_', '-', or '.' without '..'");
    }
    Ok(())
}

#[derive(Clone, Default)]
pub struct StreamManager {
    streams: Arc<RwLock<HashMap<String, StreamDefinition>>>,
    kv: Option<Arc<dyn KvStore>>,
    op_lock: Arc<AsyncMutex<()>>,
}

impl StreamManager {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn new_with_kv(kv: Arc<dyn KvStore>) -> Self {
        Self {
            streams: Arc::new(RwLock::new(HashMap::new())),
            kv: Some(kv),
            op_lock: Arc::new(AsyncMutex::new(())),
        }
    }

    async fn persist(&self, namespace: &str, key: &str, val: &str) -> Result<()> {
        if let Some(kv) = &self.kv {
            kv.set(namespace, key, val).await?;
        }
        Ok(())
    }

    async fn unpersist(&self, namespace: &str, key: &str) -> Result<()> {
        if let Some(kv) = &self.kv {
            kv.delete(namespace, key).await?;
        }
        Ok(())
    }

    pub async fn create_stream(&self, def: StreamDefinition) -> Result<()> {
        let _guard = self.op_lock.lock().await;
        {
            let map = self.streams.read();
            if map.contains_key(&def.name) {
                bail!("Stream {} already exists", def.name);
            }
        }
        let snapshot = serde_json::to_string(&def)?;
        self.persist("streams", &def.name, &snapshot).await?;
        self.streams.write().insert(def.name.clone(), def);
        Ok(())
    }

    pub async fn update_stream(&self, def: StreamDefinition) -> Result<()> {
        let _guard = self.op_lock.lock().await;
        {
            let map = self.streams.read();
            if !map.contains_key(&def.name) {
                bail!("Stream {} not found", def.name);
            }
        }
        let snapshot = serde_json::to_string(&def)?;
        self.persist("streams", &def.name, &snapshot).await?;
        self.streams.write().insert(def.name.clone(), def);
        Ok(())
    }

    pub fn get_stream(&self, name: &str) -> Option<StreamDefinition> {
        self.streams.read().get(name).cloned()
    }

    pub fn list_streams(&self) -> Vec<String> {
        self.streams.read().keys().cloned().collect()
    }

    pub async fn delete_stream(&self, name: &str) -> Result<()> {
        let _guard = self.op_lock.lock().await;
        {
            let map = self.streams.read();
            if !map.contains_key(name) {
                bail!("Stream {} not found", name);
            }
        }
        self.unpersist("streams", name).await?;
        self.streams.write().remove(name);
        Ok(())
    }

    /// Repopulates definitions previously stored under the `streams`
    /// namespace, skipping corrupt entries.
    pub async fn load_from_kv(&self, kv: &Arc<dyn KvStore>) -> Result<()> {
        for (key, val) in kv.list_all("streams").await? {
            match serde_json::from_str::<StreamDefinition>(&val) {
                Ok(def) => {
                    self.streams.write().insert(def.name.clone(), def);
                }
                Err(e) => {
                    tracing::warn!("Skipping corrupt stream entry {}: {}", key, e);
                }
            }
        }
        Ok(())
    }
}

pub type TableRow = HashMap<String, Value>;

#[derive(Clone, Default)]
pub struct TableManager {
    tables: Arc<RwLock<HashMap<String, TableDefinition>>>,
    rows: Arc<RwLock<HashMap<String, VecDeque<TableRow>>>>,
    kv: Option<Arc<dyn KvStore>>,
    op_lock: Arc<AsyncMutex<()>>,
}

impl TableManager {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn new_with_kv(kv: Arc<dyn KvStore>) -> Self {
        Self {
            tables: Arc::new(RwLock::new(HashMap::new())),
            rows: Arc::new(RwLock::new(HashMap::new())),
            kv: Some(kv),
            op_lock: Arc::new(AsyncMutex::new(())),
        }
    }

    async fn persist(&self, namespace: &str, key: &str, val: &str) -> Result<()> {
        if let Some(kv) = &self.kv {
            kv.set(namespace, key, val).await?;
        }
        Ok(())
    }

    async fn unpersist(&self, namespace: &str, key: &str) -> Result<()> {
        if let Some(kv) = &self.kv {
            kv.delete(namespace, key).await?;
        }
        Ok(())
    }

    /// Appends or updates a lookup row in a table.
    /// When KEY / PRIMARY_KEY option is configured on the table, matches are replaced in-place.
    /// When RETAIN_SIZE is configured, oldest rows beyond RETAIN_SIZE are pruned.
    pub fn insert_table_row(&self, table: &str, row: HashMap<String, Value>) {
        let def = self.get_table(table);
        let key_col = def.as_ref().and_then(|d| {
            d.options
                .iter()
                .find(|(k, _)| {
                    k.eq_ignore_ascii_case("KEY") || k.eq_ignore_ascii_case("PRIMARY_KEY")
                })
                .map(|(_, v)| v.clone())
        });
        let retain_size: Option<usize> = def.as_ref().and_then(|d| {
            d.options
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case("RETAIN_SIZE"))
                .and_then(|(_, v)| v.parse().ok())
        });
        let mut rows_map = self.rows.write();
        let rows = rows_map.entry(table.to_string()).or_default();
        if let Some(ref k) = key_col {
            if let Some(target_val) = row.get(k) {
                if let Some(pos) = rows.iter().position(|r| r.get(k) == Some(target_val)) {
                    rows[pos] = row;
                    return;
                }
            }
        }
        rows.push_back(row);
        let max_size = retain_size.unwrap_or(if key_col.is_some() { usize::MAX } else { 100 });
        while rows.len() > max_size {
            rows.pop_front();
        }
    }

    /// Returns all lookup rows stored for a table (empty when none).
    pub fn get_table_rows(&self, table: &str) -> Vec<HashMap<String, Value>> {
        self.rows
            .read()
            .get(table)
            .map(|r| r.iter().cloned().collect())
            .unwrap_or_default()
    }

    pub async fn create_table(&self, def: TableDefinition) -> Result<()> {
        let _guard = self.op_lock.lock().await;
        {
            let map = self.tables.read();
            if map.contains_key(&def.name) {
                bail!("Table {} already exists", def.name);
            }
        }
        let snapshot = serde_json::to_string(&def)?;
        self.persist("tables", &def.name, &snapshot).await?;
        self.tables.write().insert(def.name.clone(), def);
        Ok(())
    }

    pub async fn update_table(&self, def: TableDefinition) -> Result<()> {
        let _guard = self.op_lock.lock().await;
        {
            let map = self.tables.read();
            if !map.contains_key(&def.name) {
                bail!("Table {} not found", def.name);
            }
        }
        let snapshot = serde_json::to_string(&def)?;
        self.persist("tables", &def.name, &snapshot).await?;
        self.tables.write().insert(def.name.clone(), def);
        Ok(())
    }

    pub fn get_table(&self, name: &str) -> Option<TableDefinition> {
        self.tables.read().get(name).cloned()
    }

    pub fn list_tables(&self) -> Vec<String> {
        self.tables.read().keys().cloned().collect()
    }

    pub fn list_table_definitions(&self) -> Vec<TableDefinition> {
        self.tables.read().values().cloned().collect()
    }

    pub async fn delete_table(&self, name: &str) -> Result<()> {
        let _guard = self.op_lock.lock().await;
        {
            let map = self.tables.read();
            if !map.contains_key(name) {
                bail!("Table {} not found", name);
            }
        }
        self.unpersist("tables", name).await?;
        self.tables.write().remove(name);
        self.rows.write().remove(name);
        Ok(())
    }

    /// Repopulates table definitions previously stored under the `tables`
    /// namespace, skipping corrupt entries. Lookup rows are runtime data and
    /// are intentionally not restored.
    pub async fn load_from_kv(&self, kv: &Arc<dyn KvStore>) -> Result<()> {
        for (key, val) in kv.list_all("tables").await? {
            match serde_json::from_str::<TableDefinition>(&val) {
                Ok(def) => {
                    self.tables.write().insert(def.name.clone(), def);
                }
                Err(e) => {
                    tracing::warn!("Skipping corrupt table entry {}: {}", key, e);
                }
            }
        }
        Ok(())
    }
}

#[derive(Clone, Default)]
pub struct SchemaManager {
    schemas: Arc<RwLock<HashMap<String, SchemaDefinition>>>,
    kv: Option<Arc<dyn KvStore>>,
    op_lock: Arc<AsyncMutex<()>>,
}

impl SchemaManager {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn new_with_kv(kv: Arc<dyn KvStore>) -> Self {
        Self {
            schemas: Arc::new(RwLock::new(HashMap::new())),
            kv: Some(kv),
            op_lock: Arc::new(AsyncMutex::new(())),
        }
    }

    fn storage_key(kind: &str, name: &str) -> String {
        format!("{}/{}", kind, name)
    }

    pub async fn register_schema(&self, def: SchemaDefinition) -> Result<()> {
        let _guard = self.op_lock.lock().await;
        let key = Self::storage_key(&def.kind, &def.name);
        let snapshot = serde_json::to_string(&def)?;
        if let Some(kv) = &self.kv {
            kv.set("schemas", &key, &snapshot).await?;
        }
        self.schemas.write().insert(key, def);
        Ok(())
    }

    pub fn get_schema(&self, kind: &str, name: &str) -> Option<SchemaDefinition> {
        self.schemas
            .read()
            .get(&Self::storage_key(kind, name))
            .cloned()
    }

    /// Sorted schema names registered under one kind.
    pub fn list_schemas(&self, kind: &str) -> Vec<String> {
        let mut names: Vec<String> = self
            .schemas
            .read()
            .values()
            .filter(|def| def.kind == kind)
            .map(|def| def.name.clone())
            .collect();
        names.sort();
        names
    }

    pub async fn delete_schema(&self, kind: &str, name: &str) -> Result<()> {
        let _guard = self.op_lock.lock().await;
        let key = Self::storage_key(kind, name);
        {
            let map = self.schemas.read();
            if !map.contains_key(&key) {
                bail!("Schema {}/{} not found", kind, name);
            }
        }
        if let Some(kv) = &self.kv {
            kv.delete("schemas", &key).await?;
        }
        self.schemas.write().remove(&key);
        Ok(())
    }

    /// Repopulates schemas previously stored under the `schemas` namespace,
    /// skipping corrupt entries.
    pub async fn load_from_kv(&self, kv: &Arc<dyn KvStore>) -> Result<()> {
        for (key, val) in kv.list_all("schemas").await? {
            match serde_json::from_str::<SchemaDefinition>(&val) {
                Ok(def) => {
                    self.schemas.write().insert(key, def);
                }
                Err(e) => {
                    tracing::warn!("Skipping corrupt schema entry {}: {}", key, e);
                }
            }
        }
        Ok(())
    }

    /// Seeds the registry from `etc/schemas/{kind}/*.proto`-style trees:
    /// each immediate subdirectory is a kind, each `*.proto` file a schema
    /// named by its file stem. Missing trees load nothing.
    pub fn load_proto_dir(&self, base: &std::path::Path) -> usize {
        let kinds = match std::fs::read_dir(base) {
            Ok(entries) => entries,
            Err(_) => return 0,
        };
        let mut loaded = 0;
        for kind_entry in kinds.flatten() {
            let kind_path = kind_entry.path();
            if !kind_path.is_dir() {
                continue;
            }
            let kind = kind_entry.file_name().to_string_lossy().into_owned();
            let files = match std::fs::read_dir(&kind_path) {
                Ok(entries) => entries,
                Err(_) => continue,
            };
            for file_entry in files.flatten() {
                let path = file_entry.path();
                if !path.is_file() || path.extension().and_then(|e| e.to_str()) != Some("proto") {
                    continue;
                }
                let name = path
                    .file_stem()
                    .map(|s| s.to_string_lossy().into_owned())
                    .unwrap_or_default();
                if name.is_empty() {
                    continue;
                }
                match std::fs::read_to_string(&path) {
                    Ok(content) => {
                        let key = Self::storage_key(&kind, &name);
                        self.schemas.write().insert(
                            key,
                            SchemaDefinition {
                                name,
                                kind: kind.clone(),
                                content: Some(content),
                                file: Some(path.to_string_lossy().into_owned()),
                            },
                        );
                        loaded += 1;
                    }
                    Err(e) => {
                        tracing::warn!("Skipping unreadable schema file {:?}: {}", path, e);
                    }
                }
            }
        }
        loaded
    }
}

pub struct ActiveRule {
    pub def: RuleDefinition,
    pub status: Arc<RwLock<RuleStatus>>,
    pub handle: Option<JoinHandle<()>>,
    pub sink_handle: Option<JoinHandle<()>>,
    pub counters: Arc<RuleCounters>,
    pub dlq_buffer: Arc<RwLock<VecDeque<DlqEnvelope>>>,
    pub dlq_capacity: usize,
}

/// Lock-free latency tracker for Prometheus gauge and histogram exposition.
/// Bucket upper bounds (microseconds): `100`, `500`, `1000`, `5000`, `+Inf`.
#[derive(Debug, Default)]
pub struct LatencyTracker {
    pub last_us: std::sync::atomic::AtomicU64,
    pub sum_us: std::sync::atomic::AtomicU64,
    pub count: std::sync::atomic::AtomicU64,
    pub buckets: [std::sync::atomic::AtomicU64; 5],
}

impl LatencyTracker {
    #[inline]
    pub fn observe(&self, latency_us: u64) {
        self.observe_batch(latency_us, 1);
    }

    #[inline]
    pub fn observe_batch(&self, total_latency_us: u64, records: u64) {
        if records == 0 {
            return;
        }
        use std::sync::atomic::Ordering::Relaxed;
        let per_record_us = total_latency_us / records;
        self.last_us.store(per_record_us, Relaxed);
        self.sum_us.fetch_add(total_latency_us, Relaxed);
        self.count.fetch_add(records, Relaxed);
        let idx = if per_record_us <= 100 {
            0
        } else if per_record_us <= 500 {
            1
        } else if per_record_us <= 1000 {
            2
        } else if per_record_us <= 5000 {
            3
        } else {
            4
        };
        self.buckets[idx].fetch_add(records, Relaxed);
    }

    pub fn reset(&self) {
        use std::sync::atomic::Ordering::Relaxed;
        self.last_us.store(0, Relaxed);
        self.sum_us.store(0, Relaxed);
        self.count.store(0, Relaxed);
        for b in &self.buckets {
            b.store(0, Relaxed);
        }
    }

    /// Returns `(last_us, [le_100, le_500, le_1000, le_5000, le_inf], sum_us, count)`.
    pub fn snapshot(&self, total_records: u64) -> (u64, [u64; 5], u64, u64) {
        use std::sync::atomic::Ordering::Relaxed;
        let last = self.last_us.load(Relaxed);
        let sum = self.sum_us.load(Relaxed);
        let timed = self.count.load(Relaxed);
        let untimed_fast = total_records.saturating_sub(timed);
        let b0 = self.buckets[0].load(Relaxed) + untimed_fast;
        let b1 = b0 + self.buckets[1].load(Relaxed);
        let b2 = b1 + self.buckets[2].load(Relaxed);
        let b3 = b2 + self.buckets[3].load(Relaxed);
        let b4 = b3 + self.buckets[4].load(Relaxed);
        let final_count = b4.max(total_records);
        (last, [b0, b1, b2, b3, final_count], sum, final_count)
    }
}

/// One bounded set of observations per configured destination. No topic,
/// payload, remote address or dynamic error text becomes a metric label.
#[derive(Debug, Default)]
pub struct DeliveryStats {
    pub online: std::sync::atomic::AtomicBool,
    pub mqtt: std::sync::atomic::AtomicBool,
    pub reconnects: std::sync::atomic::AtomicU64,
    pub confirmed: std::sync::atomic::AtomicU64,
    pub confirm_us: std::sync::atomic::AtomicU64,
    pub ambiguous: std::sync::atomic::AtomicU64,
    pub retransmits: std::sync::atomic::AtomicU64,
    pub queued: std::sync::atomic::AtomicU64,
    pub queue_bytes: std::sync::atomic::AtomicU64,
    pub oldest_ms: std::sync::atomic::AtomicU64,
    pub expired: std::sync::atomic::AtomicU64,
    pub overflow: std::sync::atomic::AtomicU64,
    pub corrupt: std::sync::atomic::AtomicU64,
    pub retried: std::sync::atomic::AtomicU64,
    pub exhausted: std::sync::atomic::AtomicU64,
    pub replayed: std::sync::atomic::AtomicU64,
    pub retry_failed: std::sync::atomic::AtomicU64,
    pub branch_dropped: std::sync::atomic::AtomicU64,
    pub branch_queued: std::sync::atomic::AtomicU64,
    pub delivered: std::sync::atomic::AtomicU64,
    pub failed: std::sync::atomic::AtomicU64,
}

impl DeliveryStats {
    pub fn snapshot(&self) -> serde_json::Value {
        use std::sync::atomic::Ordering::Relaxed;
        let oldest = self.oldest_ms.load(Relaxed);
        let age = if oldest == 0 {
            0
        } else {
            (crate::contracts::clock::wall_time_millis() as u64).saturating_sub(oldest)
        };
        serde_json::json!({
            "mqtt": self.mqtt.load(Relaxed),
            "ready": self.online.load(Relaxed),
            "oldest_age_ms":age,
            "lag_records": self.queued.load(Relaxed).saturating_add(self.branch_queued.load(Relaxed)),
            "reconnects": self.reconnects.load(Relaxed),
            "confirmed": self.confirmed.load(Relaxed),
            "confirm_us": self.confirm_us.load(Relaxed),
            "ambiguous": self.ambiguous.load(Relaxed),
            "retransmits": self.retransmits.load(Relaxed),
            "queued": self.queued.load(Relaxed),
            "queue_bytes": self.queue_bytes.load(Relaxed),
            "expired": self.expired.load(Relaxed),
            "overflow": self.overflow.load(Relaxed),
            "corrupt": self.corrupt.load(Relaxed),
            "retried": self.retried.load(Relaxed),
            "exhausted": self.exhausted.load(Relaxed),
            "replayed": self.replayed.load(Relaxed),
            "retry_failed": self.retry_failed.load(Relaxed),
            "branch_dropped": self.branch_dropped.load(Relaxed),
            "branch_queued": self.branch_queued.load(Relaxed),
            "delivered": self.delivered.load(Relaxed),
            "failed": self.failed.load(Relaxed),
        })
    }
}

/// Per-rule atomic counters. Rule tasks hold an `Arc<RuleCounters>` cloned at
/// spawn time, so the hot path never takes the global rules-map lock: counts
/// are bumped lock-free and mirrored into the status snapshot.
#[derive(Debug)]
pub struct RuleCounters {
    pub destinations: parking_lot::RwLock<Vec<Arc<DeliveryStats>>>,
    pub mqtt_inputs: parking_lot::RwLock<std::collections::BTreeMap<String, String>>,
    pub source_reconnects: std::sync::atomic::AtomicU64,
    pub source_in: Arc<std::sync::atomic::AtomicU64>,
    pub sink_out: std::sync::atomic::AtomicU64,
    pub exceptions: std::sync::atomic::AtomicU64,
    pub filtered: Arc<std::sync::atomic::AtomicU64>,
    pub enqueued: std::sync::atomic::AtomicU64,
    pub sink_failed: std::sync::atomic::AtomicU64,
    pub dropped: std::sync::atomic::AtomicU64,
    pub high_water: std::sync::atomic::AtomicU64,
    pub blocked_micros: std::sync::atomic::AtomicU64,
    pub last_exception: parking_lot::RwLock<String>,
    pub dlq_records: std::sync::atomic::AtomicU64,
    pub dlq_stages: [std::sync::atomic::AtomicU64; 5],
    pub dlq_sink_failures: std::sync::atomic::AtomicU64,
    pub source_latency: LatencyTracker,
    pub op_latency: LatencyTracker,
    pub sink_latency: LatencyTracker,
}

impl Default for RuleCounters {
    fn default() -> Self {
        Self {
            destinations: Default::default(),
            mqtt_inputs: Default::default(),
            source_reconnects: Default::default(),
            source_in: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            sink_out: std::sync::atomic::AtomicU64::new(0),
            exceptions: std::sync::atomic::AtomicU64::new(0),
            filtered: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            enqueued: std::sync::atomic::AtomicU64::new(0),
            sink_failed: std::sync::atomic::AtomicU64::new(0),
            dropped: std::sync::atomic::AtomicU64::new(0),
            high_water: std::sync::atomic::AtomicU64::new(0),
            blocked_micros: std::sync::atomic::AtomicU64::new(0),
            last_exception: parking_lot::RwLock::new(String::new()),
            dlq_records: std::sync::atomic::AtomicU64::new(0),
            dlq_stages: [
                std::sync::atomic::AtomicU64::new(0),
                std::sync::atomic::AtomicU64::new(0),
                std::sync::atomic::AtomicU64::new(0),
                std::sync::atomic::AtomicU64::new(0),
                std::sync::atomic::AtomicU64::new(0),
            ],
            dlq_sink_failures: std::sync::atomic::AtomicU64::new(0),
            source_latency: LatencyTracker::default(),
            op_latency: LatencyTracker::default(),
            sink_latency: LatencyTracker::default(),
        }
    }
}

impl RuleCounters {
    fn sync_to(&self, status: &Arc<RwLock<RuleStatus>>) {
        use std::sync::atomic::Ordering::Relaxed;
        let mut guard = status.write();
        guard.source_records_in_total = self.source_in.load(Relaxed);
        guard.sink_records_out_total = self.sink_out.load(Relaxed);
        guard.exceptions_total = self.exceptions.load(Relaxed);
        let last_exc = self.last_exception.read().clone();
        if !last_exc.is_empty() {
            guard.last_exception = last_exc.clone();
            guard.message = last_exc;
        }
        guard.source_records_filtered_total = self.filtered.load(Relaxed);
        guard.sink_records_enqueued_total = self.enqueued.load(Relaxed);
        guard.sink_records_failed_total = self.sink_failed.load(Relaxed);
        guard.dropped_by_policy_total = self.dropped.load(Relaxed);
        guard.sink_queue_high_water = self.high_water.load(Relaxed) as usize;
        guard.sink_blocked_micros_total = self.blocked_micros.load(Relaxed);
        guard.dlq_records_total = self.dlq_records.load(Relaxed);
    }

    /// Lock-free hot-path bumps (rule loops hold the Arc; no map locks).
    pub fn inc_source(&self, n: u64) {
        use std::sync::atomic::Ordering::Relaxed;
        self.source_in.fetch_add(n, Relaxed);
    }
    pub fn inc_sink_out(&self, n: u64) {
        use std::sync::atomic::Ordering::Relaxed;
        self.sink_out.fetch_add(n, Relaxed);
    }
    pub fn inc_exceptions(&self, n: u64) {
        use std::sync::atomic::Ordering::Relaxed;
        self.exceptions.fetch_add(n, Relaxed);
    }
    pub fn record_exception(&self, err: &str) {
        use std::sync::atomic::Ordering::Relaxed;
        self.exceptions.fetch_add(1, Relaxed);
        *self.last_exception.write() = err.to_string();
    }
    pub fn inc_filtered(&self, n: u64) {
        use std::sync::atomic::Ordering::Relaxed;
        self.filtered.fetch_add(n, Relaxed);
    }
    pub fn inc_enqueued(&self, n: u64) {
        use std::sync::atomic::Ordering::Relaxed;
        self.enqueued.fetch_add(n, Relaxed);
    }
    pub fn inc_sink_failed(&self, n: u64) {
        use std::sync::atomic::Ordering::Relaxed;
        self.sink_failed.fetch_add(n, Relaxed);
    }
    pub fn inc_dropped(&self, n: u64) {
        use std::sync::atomic::Ordering::Relaxed;
        self.dropped.fetch_add(n, Relaxed);
    }
    pub fn observe_high_water(&self, depth: usize) {
        use std::sync::atomic::Ordering::Relaxed;
        let prev = self.high_water.load(Relaxed);
        if (depth as u64) > prev {
            self.high_water.store(depth as u64, Relaxed);
        }
    }
    pub fn add_blocked_micros(&self, micros: u64) {
        use std::sync::atomic::Ordering::Relaxed;
        self.blocked_micros.fetch_add(micros, Relaxed);
    }
    pub fn inc_dlq(&self, stage: DlqStage) {
        use std::sync::atomic::Ordering::Relaxed;
        self.dlq_records.fetch_add(1, Relaxed);
        let idx = stage as usize;
        if idx < 5 {
            self.dlq_stages[idx].fetch_add(1, Relaxed);
        }
    }
    pub fn inc_dlq_sink_failures(&self) {
        use std::sync::atomic::Ordering::Relaxed;
        self.dlq_sink_failures.fetch_add(1, Relaxed);
    }
    pub fn dlq_records(&self) -> u64 {
        use std::sync::atomic::Ordering::Relaxed;
        self.dlq_records.load(Relaxed)
    }
    pub fn dlq_stage_records(&self, stage: DlqStage) -> u64 {
        use std::sync::atomic::Ordering::Relaxed;
        let idx = stage as usize;
        if idx < 5 {
            self.dlq_stages[idx].load(Relaxed)
        } else {
            0
        }
    }
    pub fn dlq_sink_failures(&self) -> u64 {
        use std::sync::atomic::Ordering::Relaxed;
        self.dlq_sink_failures.load(Relaxed)
    }
}

#[derive(Clone)]
pub struct RuleManager {
    rules: Arc<RwLock<HashMap<String, Arc<RwLock<ActiveRule>>>>>,
    pub stream_bus: StreamBus,
    kv: Option<Arc<dyn KvStore>>,
    rule_locks: Arc<RwLock<HashMap<String, Arc<AsyncMutex<()>>>>>,
}

/// Persisted rule envelope: the definition plus the last known lifecycle
/// status, so a restarted daemon knows which rules to resume.
#[derive(serde::Serialize, serde::Deserialize)]
struct PersistedRule {
    def: RuleDefinition,
    status: String,
}

fn extract_dlq_capacity(def: &RuleDefinition) -> usize {
    def.options
        .as_ref()
        .and_then(|o| o.get("dlq"))
        .and_then(|d| {
            d.get("buffer_capacity")
                .or_else(|| d.get("bufferCapacity"))
                .or_else(|| d.get("buffer_size"))
                .or_else(|| d.get("capacity"))
        })
        .and_then(|v| v.as_u64())
        .map(|v| v as usize)
        .unwrap_or(100)
}

impl RuleManager {
    pub fn new(stream_bus: StreamBus) -> Self {
        Self {
            rules: Arc::new(RwLock::new(HashMap::new())),
            stream_bus,
            kv: None,
            rule_locks: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    pub fn new_with_kv(stream_bus: StreamBus, kv: Arc<dyn KvStore>) -> Self {
        Self {
            rules: Arc::new(RwLock::new(HashMap::new())),
            stream_bus,
            kv: Some(kv),
            rule_locks: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    fn rule_lock(&self, id: &str) -> Arc<AsyncMutex<()>> {
        if let Some(lock) = self.rule_locks.read().get(id) {
            return Arc::clone(lock);
        }
        let mut locks = self.rule_locks.write();
        Arc::clone(
            locks
                .entry(id.to_string())
                .or_insert_with(|| Arc::new(AsyncMutex::new(()))),
        )
    }

    async fn persist_rule(&self, id: &str, def: &RuleDefinition, status: &str) -> Result<()> {
        if let Some(kv) = &self.kv {
            let envelope = serde_json::json!({ "def": def, "status": status }).to_string();
            kv.set("rules", id, &envelope).await?;
        }
        Ok(())
    }

    pub async fn save_rule_checkpoint(&self, rule_id: &str, state_json: &str) -> Result<()> {
        if let Some(kv) = &self.kv {
            kv.set("rule_checkpoints", rule_id, state_json).await?;
        }
        Ok(())
    }

    pub async fn load_rule_checkpoint(&self, rule_id: &str) -> Option<String> {
        if let Some(kv) = &self.kv {
            kv.get("rule_checkpoints", rule_id).await.ok().flatten()
        } else {
            None
        }
    }

    pub async fn delete_rule_checkpoint(&self, rule_id: &str) -> Result<()> {
        if let Some(kv) = &self.kv {
            kv.delete("rule_checkpoints", rule_id).await?;
        }
        Ok(())
    }

    async fn unpersist_rule(&self, id: &str) -> Result<()> {
        if let Some(kv) = &self.kv {
            kv.delete("rules", id).await?;
        }
        Ok(())
    }

    pub async fn create_rule(&self, def: RuleDefinition) -> Result<()> {
        validate_rule_id(&def.id)?;
        let rule_lock = self.rule_lock(&def.id);
        let _guard = rule_lock.lock().await;
        {
            let map = self.rules.read();
            if map.contains_key(&def.id) {
                bail!("Rule {} already exists", def.id);
            }
        }
        self.persist_rule(&def.id, &def, "running").await?;
        let rule_id = def.id.clone();
        let dlq_capacity = extract_dlq_capacity(&def);
        let active = ActiveRule {
            def,
            status: Arc::new(RwLock::new(RuleStatus {
                status: "running".to_string(),
                message: "".to_string(),
                source_records_in_total: 0,
                sink_records_out_total: 0,
                exceptions_total: 0,
                ..RuleStatus::default()
            })),
            handle: None,
            sink_handle: None,
            counters: Arc::new(RuleCounters::default()),
            dlq_buffer: Arc::new(RwLock::new(VecDeque::with_capacity(dlq_capacity))),
            dlq_capacity,
        };
        self.rules
            .write()
            .insert(rule_id, Arc::new(RwLock::new(active)));
        Ok(())
    }

    pub fn get_rule(&self, id: &str) -> Option<RuleDefinition> {
        self.rules.read().get(id).map(|r| r.read().def.clone())
    }

    pub async fn update_rule(&self, def: RuleDefinition) -> Result<bool> {
        self.update_rule_with_cleanup(def, || {}).await
    }

    pub async fn update_rule_with_cleanup<F>(
        &self,
        def: RuleDefinition,
        on_commit: F,
    ) -> Result<bool>
    where
        F: FnOnce() + Send + 'static,
    {
        self.begin_update_with_cleanup(def, on_commit)
            .await
            .map(|guard| guard.was_running())
    }

    /// Begins a per-rule serialized update, holding the per-rule lock across
    /// drain so the caller can atomically restart or roll back without another
    /// concurrent update observing the intermediate `stopped` window.
    pub async fn begin_update_with_cleanup<F>(
        &self,
        def: RuleDefinition,
        on_commit: F,
    ) -> Result<RuleUpdateGuard>
    where
        F: FnOnce() + Send + 'static,
    {
        validate_rule_id(&def.id)?;
        let rule_lock = self.rule_lock(&def.id);
        let guard = rule_lock.lock_owned().await;
        let rule_arc = {
            let map = self.rules.read();
            map.get(&def.id)
                .cloned()
                .ok_or_else(|| anyhow::anyhow!("Rule {} not found", def.id))?
        };
        let (was_running, prev_def) = {
            let active = rule_arc.read();
            let is_running = active.status.read().status == "running";
            (is_running, active.def.clone())
        };
        if !was_running {
            self.persist_rule(&def.id, &def, "stopped").await?;
            rule_arc.write().def = def.clone();
            on_commit();
            return Ok(RuleUpdateGuard {
                _guard: guard,
                rule_id: def.id,
                was_running: false,
                prev_def,
            });
        }

        // Keep the rule in `stopped` through the drain so any cancellation leaves
        // a recoverable `stopped` state; callers re-start when registering the new worker.
        self.persist_rule(&def.id, &def, "stopped").await?;
        let (old_handle, old_sink_handle) = {
            let mut active = rule_arc.write();
            active.def = def.clone();
            active.status.write().status = "stopped".to_string();
            (active.handle.take(), active.sink_handle.take())
        };
        on_commit();

        let guard = drain_handles_under_lock(guard, old_handle, old_sink_handle).await?;
        Ok(RuleUpdateGuard {
            _guard: guard,
            rule_id: def.id,
            was_running: true,
            prev_def,
        })
    }

    /// Marks the updated rule as `running` while still holding `RuleUpdateGuard`.
    pub async fn commit_update_start(&self, update: &RuleUpdateGuard) -> Result<()> {
        let rule_arc = {
            let map = self.rules.read();
            map.get(&update.rule_id)
                .cloned()
                .ok_or_else(|| anyhow::anyhow!("Rule {} not found", update.rule_id))?
        };
        let def = rule_arc.read().def.clone();
        self.persist_rule(&update.rule_id, &def, "running").await?;
        let active = rule_arc.read();
        let mut status = active.status.write();
        status.status = "running".to_string();
        status.message.clear();
        Ok(())
    }

    /// Restores the previous rule definition and lifecycle status while still holding `RuleUpdateGuard`.
    pub async fn rollback_update(
        &self,
        update: &RuleUpdateGuard,
        restore_running: bool,
    ) -> Result<()> {
        let target_status = if restore_running {
            "running"
        } else {
            "stopped"
        };
        self.persist_rule(&update.rule_id, &update.prev_def, target_status)
            .await?;
        let rule_arc = {
            let map = self.rules.read();
            map.get(&update.rule_id)
                .cloned()
                .ok_or_else(|| anyhow::anyhow!("Rule {} not found", update.rule_id))?
        };
        let mut active = rule_arc.write();
        active.def = update.prev_def.clone();
        let mut status = active.status.write();
        status.status = target_status.to_string();
        status.message.clear();
        Ok(())
    }

    pub async fn update_rule_tags<F>(&self, id: &str, update_fn: F) -> Result<Vec<String>>
    where
        F: FnOnce(&mut Vec<String>),
    {
        let rule_lock = self.rule_lock(id);
        let _guard = rule_lock.lock().await;
        let rule_arc = {
            let map = self.rules.read();
            map.get(id)
                .cloned()
                .ok_or_else(|| anyhow::anyhow!("Rule {} not found", id))?
        };
        let (mut def, status_str) = {
            let active = rule_arc.read();
            let status = active.status.read().status.clone();
            (active.def.clone(), status)
        };
        update_fn(&mut def.tags);
        def.tags.sort();
        def.tags.dedup();
        self.persist_rule(id, &def, &status_str).await?;
        {
            let map = self.rules.read();
            if let Some(rule) = map.get(id) {
                rule.write().def.tags = def.tags.clone();
            }
        }
        Ok(def.tags)
    }

    pub fn list_rules(&self) -> Vec<RuleDefinition> {
        self.rules
            .read()
            .values()
            .map(|r| r.read().def.clone())
            .collect()
    }

    pub fn rule_counters(&self, id: &str) -> Option<Arc<RuleCounters>> {
        self.rules.read().get(id).map(|r| r.read().counters.clone())
    }

    pub fn rule_status_handle(&self, id: &str) -> Option<Arc<RwLock<RuleStatus>>> {
        self.rules.read().get(id).map(|r| r.read().status.clone())
    }

    pub fn get_rule_status(&self, id: &str) -> Option<RuleStatus> {
        self.rules.read().get(id).map(|r| {
            let active = r.read();
            active.counters.sync_to(&active.status);
            let snapshot = active.status.read().clone();
            snapshot
        })
    }

    fn bump(
        &self,
        id: &str,
        field: fn(&RuleCounters) -> &std::sync::atomic::AtomicU64,
        count: u64,
    ) {
        use std::sync::atomic::Ordering::Relaxed;
        let map = self.rules.read();
        if let Some(rule) = map.get(id) {
            let active = rule.read();
            field(&active.counters).fetch_add(count, Relaxed);
        }
    }

    pub fn inc_exceptions(&self, id: &str, count: u64) {
        self.bump(id, |c| &c.exceptions, count);
    }

    pub fn record_exception(&self, id: &str, err: &str) {
        let map = self.rules.read();
        if let Some(rule) = map.get(id) {
            let active = rule.read();
            active.counters.record_exception(err);
        }
    }

    pub fn inc_sink_failed(&self, id: &str, count: u64) {
        self.bump(id, |c| &c.sink_failed, count);
    }

    pub fn inc_dropped(&self, id: &str, count: u64) {
        self.bump(id, |c| &c.dropped, count);
    }

    pub fn reset_rule_metrics(&self, id: &str) -> Result<()> {
        use std::sync::atomic::Ordering::Relaxed;
        let map = self.rules.read();
        let rule_arc = map
            .get(id)
            .ok_or_else(|| anyhow::anyhow!("Rule {} not found", id))?;
        let active = rule_arc.read();
        active.counters.source_in.store(0, Relaxed);
        active.counters.sink_out.store(0, Relaxed);
        active.counters.exceptions.store(0, Relaxed);
        active.counters.filtered.store(0, Relaxed);
        active.counters.enqueued.store(0, Relaxed);
        active.counters.sink_failed.store(0, Relaxed);
        active.counters.dropped.store(0, Relaxed);
        active.counters.high_water.store(0, Relaxed);
        active.counters.blocked_micros.store(0, Relaxed);
        active.counters.dlq_records.store(0, Relaxed);
        for s in &active.counters.dlq_stages {
            s.store(0, Relaxed);
        }
        active.counters.dlq_sink_failures.store(0, Relaxed);
        active.counters.source_latency.reset();
        active.counters.op_latency.reset();
        active.counters.sink_latency.reset();
        active.counters.sync_to(&active.status);
        Ok(())
    }

    pub fn dlq_buffer(&self, id: &str) -> Option<Arc<RwLock<VecDeque<DlqEnvelope>>>> {
        self.rules
            .read()
            .get(id)
            .map(|r| r.read().dlq_buffer.clone())
    }

    pub fn get_rule_dlq(&self, id: &str) -> Option<Vec<DlqEnvelope>> {
        let map = self.rules.read();
        let rule_arc = map.get(id)?;
        let active = rule_arc.read();
        let buf = active.dlq_buffer.read();
        Some(buf.iter().cloned().collect())
    }

    pub fn clear_rule_dlq(&self, id: &str) -> Result<usize> {
        let map = self.rules.read();
        let rule_arc = map
            .get(id)
            .ok_or_else(|| anyhow::anyhow!("Rule {} not found", id))?;
        let active = rule_arc.read();
        let mut buf = active.dlq_buffer.write();
        let count = buf.len();
        buf.clear();
        Ok(count)
    }

    pub fn get_rule_dlq_stats(&self, id: &str) -> Option<DlqStats> {
        use std::sync::atomic::Ordering::Relaxed;
        let map = self.rules.read();
        let rule_arc = map.get(id)?;
        let active = rule_arc.read();
        let counters = &active.counters;
        let buf = active.dlq_buffer.read();
        Some(DlqStats {
            rule_id: id.to_string(),
            total_errors: counters.dlq_records.load(Relaxed),
            codec_decode: counters.dlq_stages[DlqStage::CodecDecode as usize].load(Relaxed),
            schema_validation: counters.dlq_stages[DlqStage::SchemaValidation as usize]
                .load(Relaxed),
            sql_eval: counters.dlq_stages[DlqStage::SqlEval as usize].load(Relaxed),
            data_template: counters.dlq_stages[DlqStage::DataTemplate as usize].load(Relaxed),
            sink_delivery: counters.dlq_stages[DlqStage::SinkDelivery as usize].load(Relaxed),
            sink_failures: counters.dlq_sink_failures.load(Relaxed),
            recent_errors: buf.iter().cloned().collect(),
        })
    }

    pub async fn halt_rule_with_error(&self, id: &str, error_msg: &str) -> Result<()> {
        let rule_lock = self.rule_lock(id);
        let _guard = rule_lock.lock().await;
        let rule_arc = {
            let map = self.rules.read();
            map.get(id)
                .cloned()
                .ok_or_else(|| anyhow::anyhow!("Rule {} not found", id))?
        };
        let snapshot = rule_arc.read().def.clone();
        self.persist_rule(id, &snapshot, "stopped").await?;
        {
            if let Some(rule_arc) = self.rules.read().get(id) {
                let mut rule = rule_arc.write();
                if let Some(handle) = rule.handle.take() {
                    handle.abort();
                }
                rule.counters.record_exception(error_msg);
                let mut st = rule.status.write();
                st.status = "stopped".to_string();
                st.last_stop_timestamp = crate::contracts::clock::wall_time_millis();
                st.message = format!("halted on error: {}", error_msg);
                st.last_exception = error_msg.to_string();
            }
        }
        Ok(())
    }

    pub fn set_rule_handle(&self, id: &str, handle: JoinHandle<()>) {
        let map = self.rules.read();
        if let Some(rule) = map.get(id) {
            let mut active = rule.write();
            if active.status.read().status != "running" {
                handle.abort();
                active.handle = None;
                return;
            }
            if let Some(old) = active.handle.replace(handle) {
                old.abort();
            }
        } else {
            handle.abort();
        }
    }

    pub fn set_rule_sink_handle(&self, id: &str, handle: JoinHandle<()>) {
        let map = self.rules.read();
        if let Some(rule) = map.get(id) {
            let mut active = rule.write();
            if active.status.read().status != "running" {
                // Do not abort: the sink worker exits on its own once its queue closes
                // and must still flush caches and batches.
                active.sink_handle = None;
                return;
            }
            active.sink_handle = Some(handle);
        }
    }

    /// Stops all in-memory rule evaluation tasks without touching their persisted
    /// KV state, so running rules resume on restart. Returns the sink worker handles
    /// so the caller can await final flushes and `SinkCache::close()`.
    pub fn shutdown_all_in_memory(&self) -> Vec<JoinHandle<()>> {
        let mut sink_handles = Vec::new();
        let map = self.rules.read();
        for rule_arc in map.values() {
            let mut active = rule_arc.write();
            if let Some(h) = active.handle.take() {
                h.abort();
            }
            if let Some(sh) = active.sink_handle.take() {
                sink_handles.push(sh);
            }
        }
        sink_handles
    }

    pub fn has_active_worker(&self, id: &str) -> bool {
        self.rules
            .read()
            .get(id)
            .map(|r| r.read().handle.is_some())
            .unwrap_or(false)
    }

    pub async fn start_rule(&self, id: &str) -> Result<()> {
        let rule_lock = self.rule_lock(id);
        let _guard = rule_lock.lock().await;
        let rule_arc = {
            let map = self.rules.read();
            map.get(id)
                .cloned()
                .ok_or_else(|| anyhow::anyhow!("Rule {} not found", id))?
        };
        let snapshot = rule_arc.read().def.clone();
        self.persist_rule(id, &snapshot, "running").await?;
        {
            if let Some(rule_arc) = self.rules.read().get(id) {
                let active = rule_arc.read();
                let mut st = active.status.write();
                st.status = "running".to_string();
                st.last_start_timestamp = crate::contracts::clock::wall_time_millis();
                st.message.clear();
            }
        }
        Ok(())
    }

    pub async fn stop_rule(&self, id: &str) -> Result<()> {
        self.stop_rule_with_cleanup(id, || {}).await
    }

    pub async fn stop_rule_with_cleanup<F>(&self, id: &str, on_commit: F) -> Result<()>
    where
        F: FnOnce() + Send + 'static,
    {
        let rule_lock = self.rule_lock(id);
        let guard = rule_lock.lock_owned().await;
        let rule_arc = {
            let map = self.rules.read();
            map.get(id)
                .cloned()
                .ok_or_else(|| anyhow::anyhow!("Rule {} not found", id))?
        };
        let snapshot = rule_arc.read().def.clone();
        self.persist_rule(id, &snapshot, "stopped").await?;
        let (old_handle, old_sink_handle) = {
            if let Some(rule_arc) = self.rules.read().get(id) {
                let mut rule = rule_arc.write();
                let handles = (rule.handle.take(), rule.sink_handle.take());
                let mut st = rule.status.write();
                st.status = "stopped".to_string();
                st.last_stop_timestamp = crate::contracts::clock::wall_time_millis();
                st.message = "canceled manually".to_string();
                handles
            } else {
                (None, None)
            }
        };
        on_commit();
        let guard = drain_handles_under_lock(guard, old_handle, old_sink_handle).await?;
        drop(guard);
        let mut locks = self.rule_locks.write();
        if let Some(lock) = locks.get(id) {
            if Arc::strong_count(lock) == 1 {
                locks.remove(id);
            }
        }
        Ok(())
    }

    /// Atomic restart lifecycle transition: drains any previous task in `stopped`
    /// state under the per-rule lock, then marks the rule `running` once drain completes.
    pub async fn restart_rule(&self, id: &str) -> Result<()> {
        self.restart_rule_with_cleanup(id, || {}).await
    }

    pub async fn restart_rule_with_cleanup<F>(&self, id: &str, on_commit: F) -> Result<()>
    where
        F: FnOnce() + Send + 'static,
    {
        let rule_lock = self.rule_lock(id);
        let guard = rule_lock.lock_owned().await;
        let rule_arc = {
            let map = self.rules.read();
            map.get(id)
                .cloned()
                .ok_or_else(|| anyhow::anyhow!("Rule {} not found", id))?
        };
        let snapshot = rule_arc.read().def.clone();
        self.persist_rule(id, &snapshot, "stopped").await?;
        let (old_handle, old_sink_handle) = {
            let mut rule = rule_arc.write();
            let handles = (rule.handle.take(), rule.sink_handle.take());
            let mut st = rule.status.write();
            st.status = "stopped".to_string();
            st.message.clear();
            handles
        };
        on_commit();
        let _guard = drain_handles_under_lock(guard, old_handle, old_sink_handle).await?;

        self.persist_rule(id, &snapshot, "running").await?;
        {
            let rule = rule_arc.read();
            let mut st = rule.status.write();
            st.status = "running".to_string();
            st.last_start_timestamp = crate::contracts::clock::wall_time_millis();
            st.message.clear();
        }
        Ok(())
    }

    pub async fn delete_rule(&self, id: &str) -> Result<()> {
        self.delete_rule_with_cleanup(id, || {}).await
    }

    pub async fn delete_rule_with_cleanup<F>(&self, id: &str, on_commit: F) -> Result<()>
    where
        F: FnOnce() + Send + 'static,
    {
        let rule_lock = self.rule_lock(id);
        let guard = rule_lock.lock_owned().await;
        {
            let map = self.rules.read();
            if !map.contains_key(id) {
                bail!("Rule {} not found", id);
            }
        }
        self.unpersist_rule(id).await?;
        let _ = self.delete_rule_checkpoint(id).await;
        let (old_handle, old_sink_handle) = {
            let mut map = self.rules.write();
            if let Some(rule_arc) = map.remove(id) {
                let mut rule = rule_arc.write();
                (rule.handle.take(), rule.sink_handle.take())
            } else {
                (None, None)
            }
        };
        on_commit();
        let guard = drain_handles_under_lock(guard, old_handle, old_sink_handle).await?;
        drop(guard);
        let mut locks = self.rule_locks.write();
        if let Some(lock) = locks.get(id) {
            if Arc::strong_count(lock) == 1 {
                locks.remove(id);
            }
        }
        Ok(())
    }

    /// Repopulates rules previously stored under the `rules` namespace,
    /// restoring each persisted lifecycle status with fresh zeroed metrics.
    /// Unknown statuses are treated as stopped so nothing auto-starts that
    /// shouldn't.
    pub async fn load_from_kv(&self, kv: &Arc<dyn KvStore>) -> Result<()> {
        for (key, val) in kv.list_all("rules").await? {
            let stored: PersistedRule = match serde_json::from_str(&val) {
                Ok(stored) => stored,
                Err(e) => {
                    tracing::warn!("Skipping corrupt rule entry {}: {}", key, e);
                    continue;
                }
            };
            let status = if stored.status == "running" {
                "running"
            } else {
                "stopped"
            };
            let dlq_capacity = extract_dlq_capacity(&stored.def);
            let active = ActiveRule {
                def: stored.def,
                status: Arc::new(RwLock::new(RuleStatus {
                    status: status.to_string(),
                    message: String::new(),
                    source_records_in_total: 0,
                    sink_records_out_total: 0,
                    exceptions_total: 0,
                    ..RuleStatus::default()
                })),
                handle: None,
                sink_handle: None,
                counters: Arc::new(RuleCounters::default()),
                dlq_buffer: Arc::new(RwLock::new(VecDeque::with_capacity(dlq_capacity))),
                dlq_capacity,
            };
            self.rules
                .write()
                .insert(active.def.id.clone(), Arc::new(RwLock::new(active)));
        }
        Ok(())
    }
}

/// Per-rule lock guard held across `begin_update_with_cleanup`, drain, and
/// replacement worker startup/rollback so concurrent updates cannot observe
/// an intermediate `stopped` state.
pub struct RuleUpdateGuard {
    _guard: tokio::sync::OwnedMutexGuard<()>,
    rule_id: String,
    was_running: bool,
    prev_def: RuleDefinition,
}

impl RuleUpdateGuard {
    pub fn was_running(&self) -> bool {
        self.was_running
    }

    pub fn prev_def(&self) -> &RuleDefinition {
        &self.prev_def
    }
}

/// Drains old rule handles inside a detached task holding the per-rule lock so
/// canceling the caller future never orphans an in-flight sink close. Returns the
/// guard when the caller is still waiting so no gap opens in the lock hold.
async fn drain_handles_under_lock(
    guard: tokio::sync::OwnedMutexGuard<()>,
    handle: Option<JoinHandle<()>>,
    sink_handle: Option<JoinHandle<()>>,
) -> Result<tokio::sync::OwnedMutexGuard<()>> {
    let (tx, rx) = tokio::sync::oneshot::channel::<tokio::sync::OwnedMutexGuard<()>>();
    tokio::spawn(async move {
        stop_rule_handles(handle, sink_handle).await;
        let _ = tx.send(guard);
    });
    rx.await
        .map_err(|_| anyhow::anyhow!("rule handle drain task aborted"))
}

const SINK_DRAIN_TIMEOUT: Duration = Duration::from_secs(5);

/// Aborts the rule compute task so its sink channel closes, then awaits both the
/// compute task and sink worker (bounded by `SINK_DRAIN_TIMEOUT`) so cache
/// flushes/cleanup finish before any replacement starts without wedging forever.
async fn stop_rule_handles(handle: Option<JoinHandle<()>>, sink_handle: Option<JoinHandle<()>>) {
    if let Some(h) = handle {
        h.abort();
        let _ = h.await;
    }
    if let Some(mut sh) = sink_handle {
        if tokio::time::timeout(SINK_DRAIN_TIMEOUT, &mut sh)
            .await
            .is_err()
        {
            tracing::warn!(
                "sink worker did not finish draining within {:?}; aborting",
                SINK_DRAIN_TIMEOUT
            );
            sh.abort();
            let _ = sh.await;
        }
    }
}

#[cfg(test)]
mod security_identifier_tests {
    use super::validate_rule_id;

    #[test]
    fn rejects_script_and_path_fragments_in_rule_ids() {
        for id in [
            "x'),alert(1),('",
            "../rules",
            "a/b",
            "<script>",
            "bad space",
            "",
        ] {
            assert!(validate_rule_id(id).is_err(), "{id}");
        }
        assert!(validate_rule_id("plant-1.rule_2").is_ok());
    }
}
