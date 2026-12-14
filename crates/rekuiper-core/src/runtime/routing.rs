//! Immutable subscriber snapshots and candidate routing for blocking queues.
//! The index is a hint only. The original predicate decides every candidate.
use super::{BusPredicate, RecordTx, StreamRecord, SubscriberFilter};
use serde_json::Value;
use std::{
    collections::HashMap,
    hash::{BuildHasher, RandomState},
    sync::OnceLock,
};

type Subscription = (RecordTx, Option<SubscriberFilter>);

#[derive(Debug, Default)]
pub(super) struct Routes {
    pub entries: Vec<Subscription>,
    index: OnceLock<Option<Index>>,
}

// A publisher may still hold the previous snapshot. Never copy its derived
// index on mutation, since even removing one entry can change all positions.
impl Clone for Routes {
    fn clone(&self) -> Self {
        Self {
            entries: self.entries.clone(),
            index: OnceLock::new(),
        }
    }
}

impl Routes {
    pub fn push(&mut self, subscription: Subscription) {
        self.index.take();
        self.entries.push(subscription);
    }

    pub fn retain(&mut self, mut keep: impl FnMut(usize, &RecordTx) -> bool) {
        self.index.take();
        let mut i = 0;
        self.entries.retain(|(tx, _)| {
            let retain = keep(i, tx);
            i += 1;
            retain
        });
    }

    fn index(&self) -> Option<&Index> {
        if self.entries.len() < MIN_GROUP {
            return None;
        }
        self.index
            .get_or_init(|| Index::new(&self.entries))
            .as_ref()
    }

    pub fn matching(&self, record: &StreamRecord) -> Vec<usize> {
        let mut result = Vec::new();
        if let Some(index) = self.index() {
            index.visit(self, record, |i| result.push(i));
            result.sort_unstable();
            let mut hits = result.iter().copied().peekable();
            // Public subscriber counters must remain immediately observable.
            for (i, (_, f)) in self.entries.iter().enumerate() {
                if hits.peek() == Some(&i) {
                    hits.next();
                } else if let Some(f) = f {
                    f.reject(1);
                }
            }
        } else {
            for (i, (_, f)) in self.entries.iter().enumerate() {
                if f.as_ref().is_none_or(|f| f.check_and_account(record)) {
                    result.push(i);
                }
            }
        }
        result
    }

    pub fn batch_matches(&self, records: &[StreamRecord]) -> Vec<(usize, Vec<usize>)> {
        assert!(records.len() <= super::ADMISSION_CHUNK_RECORDS);
        let Some(index) = self.index() else {
            // A small broadcast or a range-only group has no useful key.
            // Keep the tight scan, but check error rows once and charge
            // filtered counters only once per subscriber and chunk.
            let mut errors = [false; super::ADMISSION_CHUNK_RECORDS];
            let mut checked_errors = false;
            let mut result = Vec::with_capacity(self.entries.len());
            for (i, (_, filter)) in self.entries.iter().enumerate() {
                let Some(f) = filter else {
                    result.push((i, (0..records.len()).collect()));
                    continue;
                };
                if !checked_errors {
                    for (err, record) in errors.iter_mut().zip(records) {
                        *err = super::is_error(record);
                    }
                    checked_errors = true;
                }
                let mut rows = Vec::new();
                for (j, (record, &error)) in records.iter().zip(&errors).enumerate() {
                    if error || f.predicate.matches(record) {
                        rows.push(j);
                    }
                }
                if rows.len() < records.len() {
                    f.reject((records.len() - rows.len()) as u64);
                }
                if !rows.is_empty() {
                    result.push((i, rows));
                }
            }
            return result;
        };
        let mut matches = vec![Vec::new(); self.entries.len()];
        for (row, record) in records.iter().enumerate() {
            index.visit(self, record, |i| matches[i].push(row));
        }
        // Aggregate rejected rows per subscriber, including filters that
        // did not produce a single candidate in this chunk.
        let mut result = Vec::new();
        for (i, rows) in matches.into_iter().enumerate() {
            if let Some(f) = &self.entries[i].1 {
                let rejected = records.len() - rows.len();
                if rejected > 0 {
                    f.reject(rejected as u64);
                }
            }
            if !rows.is_empty() {
                result.push((i, rows));
            }
        }
        result
    }
}

// Small or unselective groups are cheaper to scan. Group by field so one
// lookup per record suffices for a large family of device/topic rules.
const MIN_GROUP: usize = 4;

#[derive(Debug)]
struct Index {
    hash: RandomState,
    groups: Vec<Group>,
    fallback: Vec<usize>,
}

#[derive(Debug)]
struct Group {
    // None identifies MQTT topic metadata, never an ordinary field.
    field: Option<String>,
    buckets: HashMap<u64, Vec<usize>>,
}

#[derive(Hash)]
enum Key<'a> {
    Text(&'a str),
    Number(u64),
    Bool(bool),
}

impl<'a> Key<'a> {
    fn from_value(value: &'a Value) -> Option<Self> {
        match value {
            Value::String(s) => Some(Self::Text(s)),
            Value::Bool(b) => Some(Self::Bool(*b)),
            Value::Number(n) => {
                // Equal integers and floats must reach the same bucket.
                // Signed zeros are equal. Large integers can collide after
                // conversion, so always recheck using model::values_equal.
                let x = n.as_f64()?;
                Some(Self::Number(if x == 0.0 { 0 } else { x.to_bits() }))
            }
            _ => None,
        }
    }
}

fn anchor(predicate: &BusPredicate) -> Option<(Option<&str>, Key<'_>)> {
    match predicate {
        BusPredicate::FieldEq { field, value } => Some((Some(field), Key::from_value(value)?)),
        BusPredicate::TopicEq(s) => Some((None, Key::Text(s))),
        // Use one necessary condition only. Multiple anchors would duplicate
        // deliveries, and the rest of the conjunction still needs checking.
        BusPredicate::And(parts) => parts.iter().find_map(anchor),
        _ => None,
    }
}

impl Index {
    fn new(entries: &[Subscription]) -> Option<Self> {
        let hash = RandomState::new();
        let mut fields: HashMap<Option<&str>, Vec<(usize, u64)>> = HashMap::new();
        let mut fallback = Vec::new();
        for (i, (_, filter)) in entries.iter().enumerate() {
            if let Some((field, key)) = filter.as_ref().and_then(|f| anchor(&f.predicate)) {
                fields
                    .entry(field)
                    .or_default()
                    .push((i, hash.hash_one(key)));
            } else {
                fallback.push(i);
            }
        }
        let mut groups = Vec::new();
        for (field, ids) in fields {
            if ids.len() < MIN_GROUP || ids.iter().all(|(_, k)| *k == ids[0].1) {
                fallback.extend(ids.into_iter().map(|(i, _)| i));
                continue;
            }
            let mut buckets: HashMap<_, Vec<_>> = HashMap::new();
            for (i, key) in ids {
                buckets.entry(key).or_default().push(i);
            }
            groups.push(Group {
                field: field.map(str::to_owned),
                buckets,
            });
        }
        (!groups.is_empty()).then_some(Self {
            hash,
            groups,
            fallback,
        })
    }

    fn visit(&self, routes: &Routes, record: &StreamRecord, mut emit: impl FnMut(usize)) {
        if super::is_error(record) {
            for i in 0..routes.entries.len() {
                emit(i);
            }
            return;
        }
        let mut check = |i: usize| {
            if routes.entries[i]
                .1
                .as_ref()
                .is_none_or(|f| f.predicate.matches(record))
            {
                emit(i);
            }
        };
        for &i in &self.fallback {
            check(i);
        }
        for group in &self.groups {
            let key = match &group.field {
                Some(name) => record.data.get(name).and_then(Key::from_value),
                None => super::topic_name(record).map(Key::Text),
            };
            if let Some(ids) = key.and_then(|k| group.buckets.get(&self.hash.hash_one(k))) {
                for &i in ids {
                    check(i);
                }
            }
        }
    }
}
