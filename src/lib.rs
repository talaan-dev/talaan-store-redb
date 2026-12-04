//! Event-sourced store on redb: an append-only log, the current entries, and indexes,
//! all updated together in one ACID transaction.
//!
//! Tables
//! - `events`     seq → event (JSON)                       the log, the source of truth
//! - `entries`    normalised DN → entry (JSON)             current state
//! - `tree`       root-first DN key → normalised DN        subtree = one key range
//! - `index`      "attr \0 value \0 dn" → ()               equality / prefix lookups
//! - `dn_events`  "dn \0 seq" → ()                         history, time travel
//! - `hindex`     "attr \0 value \0 dn \0 seq" → ()        every value ever held, for time travel
//! - `meta`       settings the indexes were built with

use redb::{
    Database, ReadableDatabase, ReadableTable, ReadableTableMetadata, Table, TableDefinition,
    WriteTransaction,
};
use std::collections::BTreeSet;
use std::path::Path;
use talaan_core::domain::{
    dn::{self, Scope},
    event::replay,
    filter::Filter,
};
use talaan_core::{DirectoryEvent, Entry, EntryStore, PendingEvent, StoreError};

const EVENTS: TableDefinition<u64, &[u8]> = TableDefinition::new("events");
const ENTRIES: TableDefinition<&str, &[u8]> = TableDefinition::new("entries");
const TREE: TableDefinition<&str, &str> = TableDefinition::new("tree");
const INDEX: TableDefinition<&str, ()> = TableDefinition::new("index");
const DN_EVENTS: TableDefinition<&str, ()> = TableDefinition::new("dn_events");
const HINDEX: TableDefinition<&str, ()> = TableDefinition::new("hindex");
const META: TableDefinition<&str, &str> = TableDefinition::new("meta");

/// Bumped whenever the index layout changes; a mismatch triggers a rebuild on open.
const LAYOUT: &str = "3";

/// Attributes indexed by default: what directory clients search on.
pub const DEFAULT_INDEXED: &[&str] = &[
    "objectclass",
    "uid",
    "cn",
    "sn",
    "givenname",
    "mail",
    "displayname",
    "ou",
    "member",
    "uniquemember",
    "memberuid",
    "owner",
    "manager",
    "entryuuid",
    "uidnumber",
    "gidnumber",
    "employeenumber",
];

pub struct RedbStore {
    db: Database,
    indexed: Vec<String>,
}

fn err(e: impl std::fmt::Display) -> StoreError {
    StoreError(e.to_string())
}

fn decode<T: serde::de::DeserializeOwned>(b: &[u8]) -> Result<T, StoreError> {
    serde_json::from_slice(b).map_err(err)
}

fn index_key(attr: &str, value: &str, dn: &str) -> String {
    format!("{attr}\0{}\0{dn}", value.trim().to_ascii_lowercase())
}

fn dn_event_key(dn: &str, seq: u64) -> String {
    format!("{dn}\0{seq:020}")
}

/// Keys in `[prefix, prefix + U+10FFFF)`: everything starting with `prefix`.
fn prefix_end(prefix: &str) -> String {
    format!("{prefix}\u{10FFFF}")
}

impl RedbStore {
    pub fn open(path: &Path) -> Result<Self, StoreError> {
        Self::open_with(path, DEFAULT_INDEXED)
    }

    /// Open with a custom list of indexed attributes. Indexes are rebuilt when the list or
    /// the layout changed since the file was last opened.
    pub fn open_with(path: &Path, indexed: &[&str]) -> Result<Self, StoreError> {
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir).map_err(err)?;
        }
        let db = Database::create(path).map_err(err)?;
        let mut indexed: Vec<String> = indexed.iter().map(|a| a.to_ascii_lowercase()).collect();
        indexed.sort();
        indexed.dedup();
        let store = Self { db, indexed };
        let signature = format!("{LAYOUT}:{}", store.indexed.join(","));
        let tx = store.db.begin_write().map_err(err)?;
        let current = {
            tx.open_table(ENTRIES).map_err(err)?;
            tx.open_table(EVENTS).map_err(err)?;
            tx.open_table(TREE).map_err(err)?;
            tx.open_table(INDEX).map_err(err)?;
            tx.open_table(DN_EVENTS).map_err(err)?;
            tx.open_table(HINDEX).map_err(err)?;
            let meta = tx.open_table(META).map_err(err)?;
            meta.get("signature")
                .map_err(err)?
                .map(|v| v.value().to_string())
        };
        if current.as_deref() != Some(signature.as_str()) {
            store.rebuild(&tx)?;
            tx.open_table(META)
                .map_err(err)?
                .insert("signature", signature.as_str())
                .map_err(err)?;
        }
        tx.commit().map_err(err)?;
        Ok(store)
    }

    /// Sequence number below which history was removed by `compact`, 0 if never compacted.
    pub fn compacted_before(&self) -> Result<u64, StoreError> {
        let tx = self.db.begin_read().map_err(err)?;
        let meta = tx.open_table(META).map_err(err)?;
        Ok(meta
            .get("compacted_before")
            .map_err(err)?
            .and_then(|v| v.value().parse().ok())
            .unwrap_or(0))
    }

    fn check_not_compacted(&self, seq: u64) -> Result<(), StoreError> {
        let before = self.compacted_before()?;
        // The present is always whole: every live entry keeps its newest event.
        if seq < before && seq < self.head()? {
            return Err(StoreError(format!(
                "compacted: history before seq {before} was removed by `talaan compact`"
            )));
        }
        Ok(())
    }

    /// Remove history before `before`: every event older than it goes, except each DN's newest
    /// event (the full state of a live entry, or the delete or move that ended it). The current
    /// directory and every state from `before` on stay exactly as they were, and a replica that
    /// stopped anywhere earlier still catches up to the same directory. Returns events removed.
    pub fn compact(&self, before: u64) -> Result<u64, StoreError> {
        let tx = self.db.begin_write().map_err(err)?;
        let mut removed = 0;
        {
            let dn_events = tx.open_table(DN_EVENTS).map_err(err)?;
            let mut events = tx.open_table(EVENTS).map_err(err)?;
            let mut doomed = Vec::new();
            for r in events.range(..before).map_err(err)? {
                let (k, v) = r.map_err(err)?;
                let ev: DirectoryEvent = decode(v.value())?;
                let newest = |dn: &str| -> Result<Option<u64>, StoreError> {
                    let prefix = format!("{dn}\0");
                    Ok(dn_events
                        .range(prefix.as_str()..prefix_end(&prefix).as_str())
                        .map_err(err)?
                        .next_back()
                        .transpose()
                        .map_err(err)?
                        .and_then(|(key, _)| {
                            key.value()
                                .rsplit_once('\0')
                                .and_then(|(_, s)| s.parse::<u64>().ok())
                        }))
                };
                // Keep each DN's last word, deletes and moves-away included: a replica that was
                // behind still holds older entries and must learn they are gone.
                let last_word = newest(&ev.dn)? == Some(k.value())
                    || match &ev.from {
                        Some(from) => newest(from)? == Some(k.value()),
                        None => false,
                    };
                if !last_word {
                    doomed.push(k.value());
                }
            }
            drop(dn_events);
            for seq in doomed {
                events.remove(seq).map_err(err)?;
                removed += 1;
            }
        }
        self.rebuild(&tx)?;
        let prev = {
            let meta = tx.open_table(META).map_err(err)?;
            meta.get("compacted_before")
                .map_err(err)?
                .and_then(|v| v.value().parse::<u64>().ok())
                .unwrap_or(0)
        };
        tx.open_table(META)
            .map_err(err)?
            .insert("compacted_before", before.max(prev).to_string().as_str())
            .map_err(err)?;
        tx.commit().map_err(err)?;
        Ok(removed)
    }

    /// Recreate `tree`, `index` and `dn_events` from `entries` and `events`.
    fn rebuild(&self, tx: &WriteTransaction) -> Result<(), StoreError> {
        tx.delete_table(TREE).map_err(err)?;
        tx.delete_table(INDEX).map_err(err)?;
        tx.delete_table(DN_EVENTS).map_err(err)?;
        tx.delete_table(HINDEX).map_err(err)?;
        let entries: Vec<(String, Entry)> = {
            let t = tx.open_table(ENTRIES).map_err(err)?;
            t.iter()
                .map_err(err)?
                .map(|r| {
                    r.map_err(err)
                        .and_then(|(k, v)| Ok((k.value().to_string(), decode(v.value())?)))
                })
                .collect::<Result<_, _>>()?
        };
        let mut tree = tx.open_table(TREE).map_err(err)?;
        let mut index = tx.open_table(INDEX).map_err(err)?;
        for (d, e) in &entries {
            tree.insert(dn::tree_key(d).as_str(), d.as_str())
                .map_err(err)?;
            self.index_entry(&mut index, d, e, true)?;
        }
        let mut dn_events = tx.open_table(DN_EVENTS).map_err(err)?;
        let mut hindex = tx.open_table(HINDEX).map_err(err)?;
        let events = tx.open_table(EVENTS).map_err(err)?;
        for r in events.iter().map_err(err)? {
            let (k, v) = r.map_err(err)?;
            let ev: DirectoryEvent = decode(v.value())?;
            self.index_history(&mut hindex, &ev)?;
            dn_events
                .insert(dn_event_key(&ev.dn, k.value()).as_str(), ())
                .map_err(err)?;
            if let Some(from) = &ev.from {
                dn_events
                    .insert(dn_event_key(from, k.value()).as_str(), ())
                    .map_err(err)?;
            }
        }
        Ok(())
    }

    fn index_entry(
        &self,
        index: &mut Table<&str, ()>,
        d: &str,
        e: &Entry,
        add: bool,
    ) -> Result<(), StoreError> {
        for (attr, a) in &e.attrs {
            if !self.indexed.iter().any(|x| x == attr) {
                continue;
            }
            for v in &a.values {
                let k = index_key(attr, v, d);
                if add {
                    index.insert(k.as_str(), ()).map_err(err)?;
                } else {
                    index.remove(k.as_str()).map_err(err)?;
                }
            }
        }
        Ok(())
    }

    /// Record every indexed value the entry holds after `ev` (append-only).
    fn index_history(
        &self,
        hindex: &mut Table<&str, ()>,
        ev: &DirectoryEvent,
    ) -> Result<(), StoreError> {
        let Some(e) = &ev.entry else { return Ok(()) };
        for (attr, a) in &e.attrs {
            if self.indexed.iter().any(|x| x == attr) {
                for v in &a.values {
                    hindex
                        .insert(
                            format!("{}\0{:020}", index_key(attr, v, &ev.dn), ev.seq).as_str(),
                            (),
                        )
                        .map_err(err)?;
                }
            }
        }
        Ok(())
    }

    /// Apply one event to the projection and indexes, inside `tx`.
    fn apply(&self, tx: &WriteTransaction, ev: &DirectoryEvent) -> Result<(), StoreError> {
        let mut entries = tx.open_table(ENTRIES).map_err(err)?;
        let mut tree = tx.open_table(TREE).map_err(err)?;
        let mut index = tx.open_table(INDEX).map_err(err)?;
        let mut dn_events = tx.open_table(DN_EVENTS).map_err(err)?;
        let mut remove = |d: &str, entries: &mut Table<&str, &[u8]>| -> Result<(), StoreError> {
            let old: Option<Entry> = entries
                .remove(d)
                .map_err(err)?
                .map(|v| decode(v.value()))
                .transpose()?;
            if let Some(old) = old {
                self.index_entry(&mut index, d, &old, false)?;
                tree.remove(dn::tree_key(d).as_str()).map_err(err)?;
            }
            Ok(())
        };
        if let Some(from) = &ev.from {
            remove(from, &mut entries)?;
            dn_events
                .insert(dn_event_key(from, ev.seq).as_str(), ())
                .map_err(err)?;
        }
        remove(&ev.dn, &mut entries)?;
        if let Some(e) = &ev.entry {
            entries
                .insert(
                    ev.dn.as_str(),
                    serde_json::to_vec(e).map_err(err)?.as_slice(),
                )
                .map_err(err)?;
            tree.insert(dn::tree_key(&ev.dn).as_str(), ev.dn.as_str())
                .map_err(err)?;
            self.index_entry(&mut index, &ev.dn, e, true)?;
        }
        dn_events
            .insert(dn_event_key(&ev.dn, ev.seq).as_str(), ())
            .map_err(err)?;
        self.index_history(&mut tx.open_table(HINDEX).map_err(err)?, ev)?;
        Ok(())
    }

    /// Normalised DNs an index lookup can prove are the only possible matches, or `None`
    /// when the filter cannot use an index.
    fn plan(
        &self,
        index: &impl ReadableTable<&'static str, ()>,
        f: &Filter,
    ) -> Result<Option<BTreeSet<String>>, StoreError> {
        self.plan_at(index, f, None)
    }

    /// `at`: plan against the historical index, keeping DNs that held the value at or before
    /// that sequence number.
    fn plan_at(
        &self,
        index: &impl ReadableTable<&'static str, ()>,
        f: &Filter,
        at: Option<u64>,
    ) -> Result<Option<BTreeSet<String>>, StoreError> {
        let indexed = |a: &str| self.indexed.iter().any(|x| x.eq_ignore_ascii_case(a));
        let scan =
            |prefix: String, keep: &dyn Fn(&str) -> bool| -> Result<BTreeSet<String>, StoreError> {
                let mut out = BTreeSet::new();
                for r in index
                    .range(prefix.as_str()..prefix_end(&prefix).as_str())
                    .map_err(err)?
                {
                    let (k, _) = r.map_err(err)?;
                    let mut parts = k.value().splitn(3, '\0');
                    let (_, value, rest) = (
                        parts.next(),
                        parts.next().unwrap_or(""),
                        parts.next().unwrap_or(""),
                    );
                    let d = match at {
                        None => rest,
                        Some(seq) => match rest.rsplit_once('\0') {
                            Some((d, s)) if s.parse::<u64>().is_ok_and(|s| s <= seq) => d,
                            _ => continue,
                        },
                    };
                    if keep(value) {
                        out.insert(d.to_string());
                    }
                }
                Ok(out)
            };
        Ok(match f {
            Filter::Equal(a, v) if indexed(a) => {
                let a = a.to_ascii_lowercase();
                Some(scan(
                    format!("{a}\0{}\0", v.trim().to_ascii_lowercase()),
                    &|_| true,
                )?)
            }
            Filter::Substring {
                attr,
                initial: Some(i),
                ..
            } if indexed(attr) && !i.is_empty() => {
                let a = attr.to_ascii_lowercase();
                let i = i.to_ascii_lowercase();
                Some(scan(format!("{a}\0{i}"), &|v| v.starts_with(&i))?)
            }
            Filter::Present(a) if indexed(a) && !a.eq_ignore_ascii_case("objectclass") => {
                let a = a.to_ascii_lowercase();
                Some(scan(format!("{a}\0"), &|_| true)?)
            }
            Filter::And(fs) => {
                // objectClass matches most of the directory: use it only when nothing more
                // selective is indexed. The caller re-checks the whole filter anyway.
                let is_class = |f: &Filter| matches!(f, Filter::Equal(a, _) | Filter::Present(a) if a.eq_ignore_ascii_case("objectclass"));
                let mut acc: Option<BTreeSet<String>> = None;
                for pass_class in [false, true] {
                    for f in fs.iter().filter(|f| is_class(f) == pass_class) {
                        if let Some(s) = self.plan_at(index, f, at)? {
                            acc = Some(match acc {
                                None => s,
                                Some(a) => a.intersection(&s).cloned().collect(),
                            });
                        }
                    }
                    if acc.is_some() {
                        break;
                    }
                }
                acc
            }
            Filter::Or(fs) => {
                let mut acc = BTreeSet::new();
                for f in fs {
                    match self.plan_at(index, f, at)? {
                        Some(s) => acc.extend(s),
                        None => return Ok(None),
                    }
                }
                Some(acc)
            }
            _ => None,
        })
    }

    /// The entry at `d` right after event `seq`, if it existed then.
    fn state_at(
        &self,
        dn_events: &impl ReadableTable<&'static str, ()>,
        events: &impl ReadableTable<u64, &'static [u8]>,
        d: &str,
        seq: u64,
    ) -> Result<Option<Entry>, StoreError> {
        let (lo, hi) = (dn_event_key(d, 0), dn_event_key(d, seq));
        let Some(last) = dn_events
            .range(lo.as_str()..=hi.as_str())
            .map_err(err)?
            .next_back()
        else {
            return Ok(None);
        };
        let (k, _) = last.map_err(err)?;
        let s: u64 = k
            .value()
            .rsplit_once('\0')
            .map(|(_, s)| s)
            .unwrap_or("0")
            .parse()
            .map_err(err)?;
        Ok(self
            .event(events, s)?
            .filter(|ev| ev.dn == d)
            .and_then(|ev| ev.entry))
    }

    fn event(
        &self,
        events: &impl ReadableTable<u64, &'static [u8]>,
        seq: u64,
    ) -> Result<Option<DirectoryEvent>, StoreError> {
        events
            .get(seq)
            .map_err(err)?
            .map(|v| decode(v.value()))
            .transpose()
    }
}

impl EntryStore for RedbStore {
    fn get(&self, dn: &str) -> Result<Option<Entry>, StoreError> {
        let tx = self.db.begin_read().map_err(err)?;
        let t = tx.open_table(ENTRIES).map_err(err)?;
        t.get(dn)
            .map_err(err)?
            .map(|v| decode(v.value()))
            .transpose()
    }

    fn all(&self) -> Result<Vec<Entry>, StoreError> {
        let tx = self.db.begin_read().map_err(err)?;
        let t = tx.open_table(ENTRIES).map_err(err)?;
        t.iter()
            .map_err(err)?
            .map(|r| decode(r.map_err(err)?.1.value()))
            .collect()
    }

    fn candidates(
        &self,
        base: &str,
        scope: Scope,
        filter: &Filter,
    ) -> Result<Vec<Entry>, StoreError> {
        let tx = self.db.begin_read().map_err(err)?;
        let entries = tx.open_table(ENTRIES).map_err(err)?;
        let load = |d: &str| -> Result<Option<Entry>, StoreError> {
            entries
                .get(d)
                .map_err(err)?
                .map(|v| decode(v.value()))
                .transpose()
        };
        if scope == Scope::Base {
            return Ok(load(base)?.into_iter().collect());
        }
        // 1. An index narrows the set.
        let index = tx.open_table(INDEX).map_err(err)?;
        if let Some(dns) = self.plan(&index, filter)? {
            let mut out = Vec::new();
            for d in dns.iter().filter(|d| dn::in_scope(d, base, scope)) {
                out.extend(load(d)?);
            }
            return Ok(out);
        }
        // 2. Otherwise walk only the subtree under `base`.
        if base.is_empty() {
            return entries
                .iter()
                .map_err(err)?
                .map(|r| decode(r.map_err(err)?.1.value()))
                .collect();
        }
        let tree = tx.open_table(TREE).map_err(err)?;
        let start = format!("{},", dn::tree_key(base));
        let mut out: Vec<Entry> = if scope == Scope::Sub {
            load(base)?.into_iter().collect()
        } else {
            vec![]
        };
        for r in tree
            .range(start.as_str()..prefix_end(&start).as_str())
            .map_err(err)?
        {
            let (_, d) = r.map_err(err)?;
            let d = d.value().to_string();
            if dn::in_scope(&d, base, scope) {
                out.extend(load(&d)?);
            }
        }
        Ok(out)
    }

    fn has_children(&self, parent: &str) -> Result<bool, StoreError> {
        let tx = self.db.begin_read().map_err(err)?;
        let tree = tx.open_table(TREE).map_err(err)?;
        let start = format!("{},", dn::tree_key(parent));
        Ok(tree
            .range(start.as_str()..prefix_end(&start).as_str())
            .map_err(err)?
            .next()
            .is_some())
    }

    fn commit_batch(&self, evs: Vec<PendingEvent>) -> Result<Vec<DirectoryEvent>, StoreError> {
        let tx = self.db.begin_write().map_err(err)?;
        let mut done = Vec::with_capacity(evs.len());
        {
            let (mut seq, mut last_at) = {
                let events = tx.open_table(EVENTS).map_err(err)?;
                match events.last().map_err(err)? {
                    Some((k, v)) => (k.value(), decode::<DirectoryEvent>(v.value())?.at_ms),
                    None => (0, 0),
                }
            };
            for p in evs {
                seq += 1;
                // Times never go backwards in the log, so "as of a time" can binary-search.
                last_at = p.at_ms.max(last_at);
                let ev = DirectoryEvent {
                    seq,
                    at_ms: last_at,
                    actor: p.actor,
                    dn: p.dn,
                    kind: p.kind,
                    entry: p.entry,
                    from: p.from,
                };
                tx.open_table(EVENTS)
                    .map_err(err)?
                    .insert(seq, serde_json::to_vec(&ev).map_err(err)?.as_slice())
                    .map_err(err)?;
                self.apply(&tx, &ev)?;
                done.push(ev);
            }
        }
        tx.commit().map_err(err)?;
        Ok(done)
    }

    fn import(&self, ev: &DirectoryEvent) -> Result<(), StoreError> {
        let tx = self.db.begin_write().map_err(err)?;
        {
            let mut events = tx.open_table(EVENTS).map_err(err)?;
            let last = events
                .last()
                .map_err(err)?
                .map(|(k, _)| k.value())
                .unwrap_or(0);
            // Strictly increasing; gaps are allowed because a compacted log has them.
            if ev.seq <= last {
                return Err(StoreError(format!(
                    "log out of order: have seq {last}, got {}",
                    ev.seq
                )));
            }
            // A gap means the source was compacted: this copy cannot answer for that past either.
            if ev.seq > last + 1 {
                let mut meta = tx.open_table(META).map_err(err)?;
                let prev = meta
                    .get("compacted_before")
                    .map_err(err)?
                    .and_then(|v| v.value().parse::<u64>().ok())
                    .unwrap_or(0);
                meta.insert("compacted_before", ev.seq.max(prev).to_string().as_str())
                    .map_err(err)?;
            }
            events
                .insert(ev.seq, serde_json::to_vec(ev).map_err(err)?.as_slice())
                .map_err(err)?;
        }
        self.apply(&tx, ev)?;
        tx.commit().map_err(err)
    }

    fn head(&self) -> Result<u64, StoreError> {
        let tx = self.db.begin_read().map_err(err)?;
        let t = tx.open_table(EVENTS).map_err(err)?;
        Ok(t.last().map_err(err)?.map(|(k, _)| k.value()).unwrap_or(0))
    }

    /// After `compact`, the directory can be read as of `compacted_before` onwards (older
    /// positions are refused), even though older "last word" events are kept.
    fn first_seq(&self) -> Result<u64, StoreError> {
        let before = self.compacted_before()?;
        if before > 0 {
            return Ok(before.min(self.head()?));
        }
        Ok(self.events_after(0, 1)?.first().map_or(0, |e| e.seq))
    }

    fn events_after(&self, after: u64, limit: usize) -> Result<Vec<DirectoryEvent>, StoreError> {
        let tx = self.db.begin_read().map_err(err)?;
        let t = tx.open_table(EVENTS).map_err(err)?;
        t.range(after.saturating_add(1)..)
            .map_err(err)?
            .take(limit)
            .map(|r| decode(r.map_err(err)?.1.value()))
            .collect()
    }

    fn seq_at_time(&self, at_ms: u64) -> Result<u64, StoreError> {
        // Binary search: event times never decrease (see commit_batch).
        let tx = self.db.begin_read().map_err(err)?;
        let events = tx.open_table(EVENTS).map_err(err)?;
        let (mut lo, mut hi) = (
            1u64,
            events
                .last()
                .map_err(err)?
                .map(|(k, _)| k.value())
                .unwrap_or(0),
        );
        let mut best = 0;
        while lo <= hi {
            let mid = lo + (hi - lo) / 2;
            match self.event(&events, mid)? {
                Some(e) if e.at_ms <= at_ms => {
                    best = mid;
                    lo = mid + 1;
                }
                _ => hi = mid - 1,
            }
        }
        Ok(best)
    }

    fn candidates_at(
        &self,
        seq: u64,
        base: &str,
        scope: Scope,
        filter: &Filter,
    ) -> Result<Vec<Entry>, StoreError> {
        self.check_not_compacted(seq)?;
        let tx = self.db.begin_read().map_err(err)?;
        let dn_events = tx.open_table(DN_EVENTS).map_err(err)?;
        let events = tx.open_table(EVENTS).map_err(err)?;
        if scope == Scope::Base {
            return Ok(self
                .state_at(&dn_events, &events, base, seq)?
                .into_iter()
                .collect());
        }
        let hindex = tx.open_table(HINDEX).map_err(err)?;
        match self.plan_at(&hindex, filter, Some(seq))? {
            Some(dns) => {
                let mut out = Vec::new();
                for d in dns.iter().filter(|d| dn::in_scope(d, base, scope)) {
                    out.extend(self.state_at(&dn_events, &events, d, seq)?);
                }
                Ok(out)
            }
            None => {
                drop((dn_events, events, hindex, tx));
                Ok(self
                    .entries_at(seq)?
                    .into_iter()
                    .filter(|e| dn::normalize(&e.dn).is_ok_and(|d| dn::in_scope(&d, base, scope)))
                    .collect())
            }
        }
    }

    fn entries_at(&self, seq: u64) -> Result<Vec<Entry>, StoreError> {
        self.check_not_compacted(seq)?;
        // For each DN, its last event at or before `seq` decides whether and how it existed.
        let tx = self.db.begin_read().map_err(err)?;
        let dn_events = tx.open_table(DN_EVENTS).map_err(err)?;
        let events = tx.open_table(EVENTS).map_err(err)?;
        let mut out = Vec::new();
        let mut current: Option<(String, u64)> = None;
        let flush = |cur: Option<(String, u64)>, out: &mut Vec<Entry>| -> Result<(), StoreError> {
            if let Some((d, s)) = cur
                && let Some(ev) = self.event(&events, s)?
                && ev.dn == d
                && let Some(e) = ev.entry
            {
                out.push(e);
            }
            Ok(())
        };
        for r in dn_events.iter().map_err(err)? {
            let (k, _) = r.map_err(err)?;
            let (d, s) = k
                .value()
                .rsplit_once('\0')
                .ok_or_else(|| err("bad dn_events key"))?;
            let s: u64 = s.parse().map_err(err)?;
            if current.as_ref().is_some_and(|(cd, _)| cd != d) {
                flush(current.take(), &mut out)?;
            }
            if s <= seq {
                current = Some((d.to_string(), s));
            } else if current.as_ref().is_none_or(|(cd, _)| cd != d) {
                current = None;
            }
        }
        flush(current, &mut out)?;
        Ok(out)
    }

    fn history(&self, target: &str) -> Result<Vec<DirectoryEvent>, StoreError> {
        let tx = self.db.begin_read().map_err(err)?;
        let dn_events = tx.open_table(DN_EVENTS).map_err(err)?;
        let events = tx.open_table(EVENTS).map_err(err)?;
        let prefix = format!("{target}\0");
        let mut out = Vec::new();
        for r in dn_events
            .range(prefix.as_str()..prefix_end(&prefix).as_str())
            .map_err(err)?
        {
            let (k, _) = r.map_err(err)?;
            let seq: u64 = k.value()[prefix.len()..].parse().map_err(err)?;
            out.extend(self.event(&events, seq)?);
        }
        Ok(out)
    }

    fn count(&self) -> Result<u64, StoreError> {
        let tx = self.db.begin_read().map_err(err)?;
        tx.open_table(ENTRIES).map_err(err)?.len().map_err(err)
    }
}

/// Check that `entries_at` agrees with a full replay; used by tests.
#[doc(hidden)]
pub fn replay_check(store: &RedbStore, seq: u64) -> Result<bool, StoreError> {
    let log = store.events_after(0, usize::MAX)?;
    let expected: Vec<Entry> = replay(log.iter().filter(|e| e.seq <= seq))
        .into_values()
        .collect();
    let mut got = store.entries_at(seq)?;
    got.sort_by_key(|e| dn::normalize(&e.dn).unwrap_or_default());
    Ok(got == expected)
}

#[cfg(test)]
mod tests {
    use super::*;
    use talaan_core::EventKind;

    fn pending(dn: &str, kind: EventKind, at: u64, mail: Option<&str>) -> PendingEvent {
        PendingEvent {
            at_ms: at,
            actor: "cn=admin".into(),
            dn: dn.into(),
            kind,
            entry: mail.map(|m| {
                Entry::new(dn)
                    .with("mail", &[m])
                    .with("objectClass", &["person"])
            }),
            from: None,
        }
    }

    #[test]
    fn scratch_b1_compact_keeps_state_from_before_on() {
        let dir = tempfile::tempdir().unwrap();
        let s = RedbStore::open(&dir.path().join("t.redb")).unwrap();
        let a = "uid=a,dc=x";
        let filler = |i: u64| pending(&format!("uid=f{i},dc=x"), EventKind::Added, 10 + i, Some("f"));
        s.commit(filler(1)).unwrap(); // 1
        s.commit(pending(a, EventKind::Added, 20, Some("a-v1"))).unwrap(); // 2 add
        s.commit(pending(a, EventKind::Modified, 30, Some("a-v2"))).unwrap(); // 3 modify
        s.commit(filler(4)).unwrap(); // 4
        s.commit(filler(5)).unwrap(); // 5
        s.commit(pending(a, EventKind::Modified, 60, Some("a-v3"))).unwrap(); // 6 modify
        let mut mv = pending("uid=b,dc=x", EventKind::Renamed, 70, Some("a-v3")); // 7 renamed away
        mv.from = Some(a.into());
        s.commit(mv).unwrap();
        let head = s.head().unwrap();
        let snap = |s: &RedbStore| -> Vec<(u64, Vec<String>)> {
            (4..=head).map(|q| {
                let mut v: Vec<String> = s.entries_at(q).unwrap().iter()
                    .map(|e| format!("{}={:?}", e.dn, e.get("mail"))).collect();
                v.sort(); (q, v)
            }).collect()
        };
        let before = snap(&s);
        let removed = s.compact(4).unwrap();
        eprintln!("compact(4) removed {removed} events");
        let after = snap(&s);
        for ((q, b), (_, a2)) in before.iter().zip(after.iter()) {
            if b != a2 { eprintln!("DIFF at seq {q}:\n  before: {b:?}\n  after:  {a2:?}"); }
        }
        assert_eq!(before, after, "time travel from `before` on must not change");
    }

    #[test]
    fn scratch_m3_replica_of_a_compacted_primary() {
        let dir = tempfile::tempdir().unwrap();
        let p = RedbStore::open(&dir.path().join("p.redb")).unwrap();
        for i in 0..6u64 {
            p.commit(pending(&format!("uid=u{i},dc=x"), EventKind::Added, 10 + i, Some("v1"))).unwrap();
        }
        p.commit(pending("uid=u0,dc=x", EventKind::Modified, 100, Some("v2"))).unwrap(); // 7
        p.compact(5).unwrap();
        eprintln!("primary entries_at(2): {:?}", p.entries_at(2).map(|v| v.len()));
        let r = RedbStore::open(&dir.path().join("r.redb")).unwrap();
        for ev in p.events_after(0, 1000).unwrap() { r.import(&ev).unwrap(); }
        eprintln!("replica head {} compacted_before {}", r.head().unwrap(), r.compacted_before().unwrap());
        for q in [2u64, 4, 5, 7] {
            eprintln!("seq {q}: primary {:?} | replica {:?}",
                p.entries_at(q).map(|v| v.len()).map_err(|e| e.0),
                r.entries_at(q).map(|v| v.len()).map_err(|e| e.0));
        }
    }

    #[test]
    fn scratch_q2_older_state() {
        let dir = tempfile::tempdir().unwrap();
        let s = RedbStore::open(&dir.path().join("t.redb")).unwrap();
        s.commit(pending("uid=x,dc=x", EventKind::Added, 1, Some("x1"))).unwrap(); // 1
        let mut mv = pending("uid=y,dc=x", EventKind::Renamed, 2, Some("y-at-rename")); // 2 x -> y
        mv.from = Some("uid=x,dc=x".into()); s.commit(mv).unwrap();
        s.commit(pending("uid=y,dc=x", EventKind::Modified, 3, Some("y-later"))).unwrap(); // 3
        s.commit(pending("uid=f,dc=x", EventKind::Added, 4, Some("f"))).unwrap(); // 4
        s.commit(pending("uid=y,dc=x", EventKind::Modified, 5, Some("y-after-cutoff"))).unwrap(); // 5
        let show = |s: &RedbStore| s.entries_at(4).unwrap().iter().map(|e| format!("{}={:?}", e.dn, e.get("mail"))).collect::<Vec<_>>();
        eprintln!("before compact, at 4: {:?}", show(&s));
        s.compact(4).unwrap();
        eprintln!("after  compact, at 4: {:?}", show(&s));
    }

    #[test]
    fn log_projection_and_time_travel() {
        let dir = tempfile::tempdir().unwrap();
        let s = RedbStore::open(&dir.path().join("t.redb")).unwrap();
        assert_eq!(s.head().unwrap(), 0);
        s.commit(pending("dc=x", EventKind::Added, 10, Some("a")))
            .unwrap();
        s.commit(pending("uid=a,dc=x", EventKind::Added, 20, Some("1")))
            .unwrap();
        s.commit(pending("uid=a,dc=x", EventKind::Modified, 30, Some("2")))
            .unwrap();
        let last = s
            .commit(pending("uid=a,dc=x", EventKind::Deleted, 40, None))
            .unwrap();
        assert_eq!(last.seq, 4);
        assert!(s.get("uid=a,dc=x").unwrap().is_none());
        assert!(!s.has_children("dc=x").unwrap());
        assert_eq!(s.count().unwrap(), 1);
        assert_eq!(s.seq_at_time(25).unwrap(), 2);
        assert_eq!(s.seq_at_time(5).unwrap(), 0);
        assert_eq!(s.seq_at_time(99).unwrap(), 4);
        for seq in 0..=4 {
            assert!(
                replay_check(&s, seq).unwrap(),
                "entries_at({seq}) matches replay"
            );
        }
        assert_eq!(s.history("uid=a,dc=x").unwrap().len(), 3);
        assert_eq!(s.events_after(2, 10).unwrap().len(), 2);

        // Restore into a fresh store keeps everything, and refuses gaps.
        let s2 = RedbStore::open(&dir.path().join("r.redb")).unwrap();
        let all = s.events_after(0, 100).unwrap();
        s2.import(&all[0]).unwrap();
        assert!(s2.import(&all[0]).is_err(), "the same seq twice is refused");
        let s2 = RedbStore::open(&dir.path().join("r2.redb")).unwrap();
        for ev in &all[..3] {
            s2.import(ev).unwrap();
        }
        assert_eq!(s2.head().unwrap(), 3);
        assert_eq!(
            s2.get("uid=a,dc=x").unwrap().unwrap().first("mail"),
            Some("2")
        );
    }

    #[test]
    fn indexes_tree_and_renames() {
        let dir = tempfile::tempdir().unwrap();
        let s = RedbStore::open(&dir.path().join("i.redb")).unwrap();
        s.commit(pending("dc=x", EventKind::Added, 1, None))
            .unwrap();
        s.commit(PendingEvent {
            entry: Some(Entry::new("ou=p,dc=x").with("objectClass", &["organizationalUnit"])),
            ..pending("ou=p,dc=x", EventKind::Added, 2, None)
        })
        .unwrap();
        for (i, m) in ["juan@x", "jose@x", "ana@x"].iter().enumerate() {
            let d = format!("uid=u{i},ou=p,dc=x");
            s.commit(pending(&d, EventKind::Added, 3 + i as u64, Some(m)))
                .unwrap();
        }
        let eq = |a: &str, v: &str| Filter::Equal(a.into(), v.into());
        assert_eq!(
            s.candidates("dc=x", Scope::Sub, &eq("mail", "JOSE@x"))
                .unwrap()
                .len(),
            1,
            "case-insensitive index"
        );
        let jo = Filter::Substring {
            attr: "mail".into(),
            initial: Some("j".into()),
            any: vec![],
            last: None,
        };
        assert_eq!(s.candidates("dc=x", Scope::Sub, &jo).unwrap().len(), 2);
        let both = Filter::And(vec![eq("objectclass", "person"), eq("mail", "ana@x")]);
        assert_eq!(
            s.candidates("dc=x", Scope::Sub, &both).unwrap().len(),
            1,
            "AND intersects"
        );
        // Unindexed filter: walks the subtree only.
        assert_eq!(
            s.candidates(
                "ou=p,dc=x",
                Scope::One,
                &Filter::Present("objectclass".into())
            )
            .unwrap()
            .len(),
            3
        );
        assert!(s.has_children("ou=p,dc=x").unwrap());
        assert_eq!(
            s.candidates("uid=u0,ou=p,dc=x", Scope::Base, &Filter::Undefined)
                .unwrap()
                .len(),
            1
        );

        // A rename moves the projection, tree and indexes, and history follows both names.
        let moved = s.get("uid=u0,ou=p,dc=x").unwrap().unwrap();
        s.commit(PendingEvent {
            from: Some("uid=u0,ou=p,dc=x".into()),
            entry: Some(Entry {
                dn: "uid=v0,ou=p,dc=x".into(),
                ..moved
            }),
            ..pending("uid=v0,ou=p,dc=x", EventKind::Renamed, 9, None)
        })
        .unwrap();
        assert!(s.get("uid=u0,ou=p,dc=x").unwrap().is_none());
        assert_eq!(
            s.candidates("dc=x", Scope::Sub, &eq("mail", "juan@x"))
                .unwrap()[0]
                .dn,
            "uid=v0,ou=p,dc=x"
        );
        assert_eq!(s.history("uid=u0,ou=p,dc=x").unwrap().len(), 2);
        assert_eq!(s.history("uid=v0,ou=p,dc=x").unwrap().len(), 1);
        for seq in 0..=s.head().unwrap() {
            assert!(
                replay_check(&s, seq).unwrap(),
                "entries_at({seq}) after rename"
            );
        }
        // Time travel through the historical index: juan@x lived at u0 until the rename.
        let juan = eq("mail", "juan@x");
        let before = s.candidates_at(5, "dc=x", Scope::Sub, &juan).unwrap();
        assert_eq!(before.len(), 1);
        assert_eq!(before[0].dn, "uid=u0,ou=p,dc=x");
        let after = s
            .candidates_at(s.head().unwrap(), "dc=x", Scope::Sub, &juan)
            .unwrap();
        assert_eq!(after[0].dn, "uid=v0,ou=p,dc=x");
        assert!(
            s.candidates_at(2, "dc=x", Scope::Sub, &juan)
                .unwrap()
                .is_empty(),
            "not yet added at seq 2"
        );
        assert_eq!(
            s.candidates_at(5, "uid=u0,ou=p,dc=x", Scope::Base, &Filter::Undefined)
                .unwrap()
                .len(),
            1
        );
    }

    #[test]
    fn first_seq_is_where_readable_history_starts() {
        let dir = tempfile::tempdir().unwrap();
        let s = RedbStore::open(&dir.path().join("t.redb")).unwrap();
        assert_eq!(s.first_seq().unwrap(), 0, "empty");
        for i in 0..5 {
            s.commit(pending(
                &format!("cn=f{i},dc=x"),
                EventKind::Added,
                10 + i,
                Some("m"),
            ))
            .unwrap();
        }
        assert_eq!(s.first_seq().unwrap(), 1);
        s.compact(4).unwrap();
        assert_eq!(
            s.first_seq().unwrap(),
            4,
            "the compaction point, not the oldest kept event"
        );
        assert!(s.entries_at(3).is_err() && s.entries_at(4).is_ok());
    }

    #[test]
    fn compaction_keeps_the_present_and_refuses_the_removed_past() {
        let dir = tempfile::tempdir().unwrap();
        let s = RedbStore::open(&dir.path().join("c.redb")).unwrap();
        s.commit(pending("dc=x", EventKind::Added, 1, Some("root")))
            .unwrap(); // 1
        s.commit(pending("uid=a,dc=x", EventKind::Added, 2, Some("a1")))
            .unwrap(); // 2
        s.commit(pending("uid=a,dc=x", EventKind::Modified, 3, Some("a2")))
            .unwrap(); // 3
        s.commit(pending("uid=b,dc=x", EventKind::Added, 4, Some("b")))
            .unwrap(); // 4
        s.commit(pending("uid=b,dc=x", EventKind::Deleted, 5, None))
            .unwrap(); // 5
        s.commit(pending("uid=a,dc=x", EventKind::Modified, 6, Some("a3")))
            .unwrap(); // 6
        let mut moved = pending("uid=c,dc=x", EventKind::Renamed, 7, Some("c1"));
        moved.from = Some("uid=a,dc=x".into());
        s.commit(moved).unwrap(); // 7: a moves to c
        s.commit(pending("uid=c,dc=x", EventKind::Modified, 8, Some("c2")))
            .unwrap(); // 8
        // A replica that copied up to 6 and then fell behind.
        let behind = RedbStore::open(&dir.path().join("behind.redb")).unwrap();
        for ev in s.events_after(0, 6).unwrap() {
            behind.import(&ev).unwrap();
        }
        let before_all: Vec<Entry> = s.all().unwrap();
        let removed = s.compact(9).unwrap();
        // Kept: 1 (dc=x's only event), 5 (b's delete), 7 (a's last word: moved away), 8.
        assert_eq!(removed, 4);
        assert_eq!(s.all().unwrap(), before_all, "the present is unchanged");
        assert_eq!(
            s.events_after(0, 10)
                .unwrap()
                .iter()
                .map(|e| e.seq)
                .collect::<Vec<_>>(),
            vec![1, 5, 7, 8]
        );
        assert!(
            replay_check(&s, 8).unwrap(),
            "replaying the compacted log gives the present"
        );
        assert!(s.entries_at(3).unwrap_err().0.starts_with("compacted:"));
        assert!(
            s.candidates_at(
                8,
                "dc=x",
                Scope::Sub,
                &Filter::Equal("mail".into(), "c2".into())
            )
            .unwrap()
            .len()
                == 1
        );
        // A compacted log can be restored or replicated: gaps are fine, order is not.
        let s2 = RedbStore::open(&dir.path().join("c2.redb")).unwrap();
        for ev in s.events_after(0, 10).unwrap() {
            s2.import(&ev).unwrap();
        }
        assert!(
            s2.import(&s.events_after(0, 1).unwrap()[0]).is_err(),
            "no going back"
        );
        assert_eq!(s2.all().unwrap(), before_all);
        assert!(
            s2.entries_at(3).unwrap_err().0.starts_with("compacted:"),
            "the copy refuses the past it never received"
        );
        // The behind replica catches up across the compacted range and ends up identical:
        // it learns that b was deleted and a moved, though their other events are gone.
        for ev in s.events_after(behind.head().unwrap(), 10).unwrap() {
            behind.import(&ev).unwrap();
        }
        assert_eq!(behind.all().unwrap(), before_all);
    }

    #[test]
    fn reopening_with_new_index_settings_rebuilds() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("re.redb");
        {
            let s = RedbStore::open_with(&p, &["uid"]).unwrap();
            s.commit(pending("uid=a,dc=x", EventKind::Added, 1, Some("m@x")))
                .unwrap();
            // mail not indexed: the filter cannot narrow, so the whole tree is returned.
            assert!(
                s.candidates("", Scope::Sub, &Filter::Equal("mail".into(), "zzz".into()))
                    .unwrap()
                    .len()
                    == 1
            );
        }
        let s = RedbStore::open_with(&p, &["uid", "mail"]).unwrap();
        assert!(
            s.candidates("", Scope::Sub, &Filter::Equal("mail".into(), "zzz".into()))
                .unwrap()
                .is_empty(),
            "now indexed"
        );
        assert_eq!(
            s.candidates("", Scope::Sub, &Filter::Equal("mail".into(), "m@x".into()))
                .unwrap()
                .len(),
            1
        );
    }
}
