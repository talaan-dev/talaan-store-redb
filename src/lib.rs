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

/// The last sequence number in `events`, 0 when the log is empty.
fn head_of(events: &impl ReadableTable<u64, &'static [u8]>) -> Result<u64, StoreError> {
    Ok(events
        .last()
        .map_err(err)?
        .map(|(k, _)| k.value())
        .unwrap_or(0))
}

/// A numeric META entry, 0 when absent.
fn meta_u64(
    meta: &impl ReadableTable<&'static str, &'static str>,
    key: &str,
) -> Result<u64, StoreError> {
    Ok(meta
        .get(key)
        .map_err(err)?
        .and_then(|v| v.value().parse().ok())
        .unwrap_or(0))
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

    /// The sequence `compact` has scanned up to: the last cut, 0 if never compacted. Unlike
    /// `compacted_before` it moves only in `compact`, never by a raised boundary or a gapped import.
    pub fn compacted_scanned(&self) -> Result<u64, StoreError> {
        let tx = self.db.begin_read().map_err(err)?;
        meta_u64(&tx.open_table(META).map_err(err)?, "compacted_scanned")
    }

    /// Append one imported event inside `tx` (see `import`): strictly after the last one, a gap
    /// recorded as a compaction boundary.
    fn import_in(&self, tx: &WriteTransaction, ev: &DirectoryEvent) -> Result<(), StoreError> {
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
        self.apply(tx, ev)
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
    /// event below `before` (its state at the cutoff, or the delete or move that ended it before
    /// then). Every state from `before` on stays exactly as it was, and a replica that stopped
    /// anywhere earlier still catches up to the same directory. Returns events removed.
    ///
    /// Incremental: only the events since the previous compaction are scanned, plus the last
    /// word before it of each DN they touch; only the doomed rows are deleted, and the present
    /// (`entries`, `tree`, `index`) is untouched. `before` above head + 1 is clamped to head + 1.
    /// `before` at or below the point compaction has scanned to changes nothing and returns 0. A
    /// boundary raised by `raise_compacted_before` does not count: events below it were never checked.
    pub fn compact(&self, before: u64) -> Result<u64, StoreError> {
        // A no-op needs no write transaction; the check is repeated under the write lock below.
        {
            let tx = self.db.begin_read().map_err(err)?;
            let head = head_of(&tx.open_table(EVENTS).map_err(err)?)?;
            let scanned = meta_u64(&tx.open_table(META).map_err(err)?, "compacted_scanned")?;
            if before.min(head + 1) <= scanned {
                return Ok(0);
            }
        }
        let tx = self.db.begin_write().map_err(err)?;
        let (before, prev, scanned) = {
            let head = head_of(&tx.open_table(EVENTS).map_err(err)?)?;
            let meta = tx.open_table(META).map_err(err)?;
            (
                before.min(head + 1),
                meta_u64(&meta, "compacted_before")?,
                meta_u64(&meta, "compacted_scanned")?,
            )
        };
        if before <= scanned {
            return Ok(0);
        }
        let mut doomed = Vec::new();
        {
            let dn_events = tx.open_table(DN_EVENTS).map_err(err)?;
            let events = tx.open_table(EVENTS).map_err(err)?;
            // The last event below `cut` that touched `dn`, as its target or as a move's source.
            let last_touch = |dn: &str, cut: u64| -> Result<Option<u64>, StoreError> {
                let prefix = format!("{dn}\0");
                Ok(dn_events
                    .range(prefix.as_str()..dn_event_key(dn, cut).as_str())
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
            // Keep each DN's last word before the cutoff, deletes and moves-away included: a
            // replica that was behind still holds older entries and must learn they are gone.
            let kept = |ev: &DirectoryEvent, seq: u64| -> Result<bool, StoreError> {
                let last = |dn: &str| Ok::<_, StoreError>(last_touch(dn, before)? == Some(seq));
                Ok(last(&ev.dn)?
                    || match &ev.from {
                        Some(from) => last(from)?,
                        None => false,
                    })
            };
            let mut touched = BTreeSet::new();
            for r in events.range(scanned..before).map_err(err)? {
                let (k, v) = r.map_err(err)?;
                let ev: DirectoryEvent = decode(v.value())?;
                if !kept(&ev, k.value())? {
                    doomed.push(k.value());
                }
                touched.insert(ev.dn.clone());
                touched.extend(ev.from.clone());
            }
            // A DN's last word before `scanned` is a candidate again if the window touched it: the
            // window may hold its newer event. Earlier events were settled by the last compaction.
            let mut older = BTreeSet::new();
            for dn in &touched {
                older.extend(last_touch(dn, scanned)?);
            }
            for seq in older {
                let ev = self
                    .event(&events, seq)?
                    .ok_or_else(|| err(format!("dn_events names a missing event {seq}")))?;
                if !kept(&ev, seq)? {
                    doomed.push(seq);
                }
            }
        }
        let mut removed = 0;
        {
            let mut events = tx.open_table(EVENTS).map_err(err)?;
            let mut dn_events = tx.open_table(DN_EVENTS).map_err(err)?;
            let mut hindex = tx.open_table(HINDEX).map_err(err)?;
            for seq in doomed {
                let ev: DirectoryEvent = events
                    .remove(seq)
                    .map_err(err)?
                    .ok_or_else(|| err(format!("missing event {seq}")))
                    .and_then(|v| decode(v.value()))?;
                dn_events
                    .remove(dn_event_key(&ev.dn, seq).as_str())
                    .map_err(err)?;
                if let Some(from) = &ev.from {
                    dn_events
                        .remove(dn_event_key(from, seq).as_str())
                        .map_err(err)?;
                }
                self.index_history(&mut hindex, &ev, false)?;
                removed += 1;
            }
        }
        {
            let mut meta = tx.open_table(META).map_err(err)?;
            meta.insert("compacted_before", before.max(prev).to_string().as_str())
                .map_err(err)?;
            meta.insert("compacted_scanned", before.to_string().as_str())
                .map_err(err)?;
        }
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
            self.index_history(&mut hindex, &ev, true)?;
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

    /// Record (`add`) or drop the indexed values the entry holds after `ev`. History is append-only;
    /// compaction drops the rows of the events it removes.
    fn index_history(
        &self,
        hindex: &mut Table<&str, ()>,
        ev: &DirectoryEvent,
        add: bool,
    ) -> Result<(), StoreError> {
        let Some(e) = &ev.entry else { return Ok(()) };
        for (attr, a) in &e.attrs {
            if self.indexed.iter().any(|x| x == attr) {
                for v in &a.values {
                    let k = format!("{}\0{:020}", index_key(attr, v, &ev.dn), ev.seq);
                    if add {
                        hindex.insert(k.as_str(), ()).map_err(err)?;
                    } else {
                        hindex.remove(k.as_str()).map_err(err)?;
                    }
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
        self.index_history(&mut tx.open_table(HINDEX).map_err(err)?, ev, true)?;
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
        self.import_in(&tx, ev)?;
        tx.commit().map_err(err)
    }

    /// One write transaction for the whole batch: committed only if every event imports, so
    /// after an error none of them is in the store.
    fn import_batch(&self, evs: &[DirectoryEvent]) -> Result<(), StoreError> {
        let tx = self.db.begin_write().map_err(err)?;
        for ev in evs {
            self.import_in(&tx, ev)?;
        }
        tx.commit().map_err(err)
    }

    fn head(&self) -> Result<u64, StoreError> {
        let tx = self.db.begin_read().map_err(err)?;
        let t = tx.open_table(EVENTS).map_err(err)?;
        Ok(t.last().map_err(err)?.map(|(k, _)| k.value()).unwrap_or(0))
    }

    fn compacted_before(&self) -> Result<u64, StoreError> {
        RedbStore::compacted_before(self)
    }

    /// Recorded where `compact` records its own cut, so time travel refuses below it and
    /// `first_seq` starts there, the same way. Only ever raised.
    fn raise_compacted_before(&self, seq: u64) -> Result<(), StoreError> {
        let tx = self.db.begin_write().map_err(err)?;
        {
            let mut meta = tx.open_table(META).map_err(err)?;
            let prev = meta
                .get("compacted_before")
                .map_err(err)?
                .and_then(|v| v.value().parse::<u64>().ok())
                .unwrap_or(0);
            if seq > prev {
                meta.insert("compacted_before", seq.to_string().as_str())
                    .map_err(err)?;
            }
        }
        tx.commit().map_err(err)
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
    use std::sync::Arc;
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

    /// Compaction removes history only before the cutoff: every answer from the cutoff on is the
    /// same as before it, whatever happened to each entry after it.
    #[test]
    fn compact_keeps_every_state_from_the_cutoff_on() {
        let history = |s: &RedbStore| {
            let ev = |dn: &str, kind, at, mail: Option<&str>| {
                s.commit(pending(dn, kind, at, mail)).unwrap()
            };
            let (a, b, c) = ("uid=a,dc=x", "uid=b,dc=x", "uid=c,dc=x");
            ev("uid=f,dc=x", EventKind::Added, 1, Some("f")); // 1
            ev(a, EventKind::Added, 2, Some("a1")); // 2
            ev(a, EventKind::Modified, 3, Some("a2")); // 3
            ev(c, EventKind::Added, 4, Some("c1")); // 4
            ev(c, EventKind::Deleted, 5, None); // 5: gone before later cutoffs
            ev(b, EventKind::Added, 6, Some("b1")); // 6
            ev(a, EventKind::Modified, 7, Some("a3")); // 7: a changes again after early cutoffs
            let mut mv = pending("uid=a2,dc=x", EventKind::Renamed, 8, Some("a3")); // 8: a moves away
            mv.from = Some(a.into());
            s.commit(mv).unwrap();
            ev(b, EventKind::Modified, 9, Some("b2")); // 9
            // d is renamed to e, which changes before and after later cutoffs: the rename stays as
            // d's last word, and e's state at the cutoff must be its change at 11, not the rename.
            ev("uid=d,dc=x", EventKind::Added, 10, Some("d1")); // 10
            let mut mv = pending("uid=e,dc=x", EventKind::Renamed, 11, Some("e-at-rename")); // 11
            mv.from = Some("uid=d,dc=x".into());
            s.commit(mv).unwrap();
            ev("uid=e,dc=x", EventKind::Modified, 12, Some("e2")); // 12
            ev("uid=g,dc=x", EventKind::Added, 13, Some("g")); // 13
            ev("uid=e,dc=x", EventKind::Modified, 14, Some("e3")); // 14
        };
        let answers = |s: &RedbStore, from: u64| -> Vec<(u64, Vec<String>)> {
            (from..=s.head().unwrap())
                .map(|q| {
                    let mut v: Vec<String> = s
                        .entries_at(q)
                        .unwrap()
                        .iter()
                        .map(|e| format!("{}={:?}", e.dn, e.get("mail")))
                        .collect();
                    v.sort();
                    (q, v)
                })
                .collect()
        };
        for before in 1..=14 {
            let dir = tempfile::tempdir().unwrap();
            let s = RedbStore::open(&dir.path().join("t.redb")).unwrap();
            history(&s);
            let truth = answers(&s, before);
            // Each DN's history from the cutoff on must be untouched too.
            let dns = ["a", "a2", "b", "c", "d", "e", "f", "g"].map(|u| format!("uid={u},dc=x"));
            let histories = |s: &RedbStore| -> Vec<Vec<u64>> {
                dns.iter()
                    .map(|dn| {
                        s.history(dn)
                            .unwrap_or_default()
                            .iter()
                            .map(|e| e.seq)
                            .filter(|q| *q >= before)
                            .collect()
                    })
                    .collect()
            };
            let truth_history = histories(&s);
            s.compact(before).unwrap();
            assert_eq!(
                answers(&s, before),
                truth,
                "compact({before}) changed an answer at or after it"
            );
            assert_eq!(
                histories(&s),
                truth_history,
                "compact({before}) changed a history at or after it"
            );
            if before > 1 {
                assert!(
                    s.entries_at(before - 1).is_err(),
                    "compact({before}) must refuse earlier points"
                );
            }
        }
    }

    /// A batch is one transaction: when its last event fails (a seq already in the batch), the
    /// earlier ones aren't stored either, nor the compaction boundary a gap in it raised.
    #[test]
    fn a_failed_import_batch_stores_none_of_it() {
        let dir = tempfile::tempdir().unwrap();
        let s = RedbStore::open(&dir.path().join("t.redb")).unwrap();
        for i in 0..3u64 {
            s.commit(pending(
                &format!("uid=u{i},dc=x"),
                EventKind::Added,
                10 + i,
                Some("a@x"),
            ))
            .unwrap();
        }
        let all = s.events_after(0, 10).unwrap();
        let s2 = Arc::new(RedbStore::open(&dir.path().join("b.redb")).unwrap());
        // 1, then 3 (a gap: raises the boundary), then 3 again: refused.
        let bad = vec![all[0].clone(), all[2].clone(), all[2].clone()];
        assert!(batch(&s2, bad).is_err());
        assert_eq!(s2.head().unwrap(), 0, "nothing stored");
        assert_eq!(s2.get("uid=u0,dc=x").unwrap(), None);
        assert!(s2.history("uid=u0,dc=x").unwrap().is_empty());
        assert_eq!(s2.compacted_before().unwrap(), 0, "boundary not raised");
        // The whole log in one batch goes in, also when retried after a failed one.
        batch(&s2, all.clone()).unwrap();
        assert_eq!(s2.head().unwrap(), 3);
        assert!(s2.get("uid=u2,dc=x").unwrap().is_some());
    }

    /// import_batch on another thread, failing (not hanging) if it blocks: a nested write
    /// transaction inside the batch's would wait forever in redb.
    fn batch(s: &Arc<RedbStore>, evs: Vec<DirectoryEvent>) -> Result<(), StoreError> {
        let (tx, rx) = std::sync::mpsc::channel();
        let s = Arc::clone(s);
        std::thread::spawn(move || tx.send(s.import_batch(&evs)));
        rx.recv_timeout(std::time::Duration::from_secs(20))
            .expect("import_batch hung: a write transaction nested in the batch's?")
    }

    /// Empty batches, a batch after stored events, a gap at the first event, and two gaps in one
    /// batch (the boundary is the last gap).
    #[test]
    fn import_batch_edge_cases() {
        let dir = tempfile::tempdir().unwrap();
        let s = RedbStore::open(&dir.path().join("t.redb")).unwrap();
        for i in 0..5u64 {
            s.commit(pending(
                &format!("uid=u{i},dc=x"),
                EventKind::Added,
                10 + i,
                None,
            ))
            .unwrap();
        }
        let all = s.events_after(0, 10).unwrap();

        let a = Arc::new(RedbStore::open(&dir.path().join("a.redb")).unwrap());
        batch(&a, vec![]).unwrap();
        assert_eq!(a.head().unwrap(), 0, "an empty batch is a no-op");
        a.import(&all[0]).unwrap();
        batch(&a, all[1..].to_vec()).unwrap();
        assert_eq!(a.head().unwrap(), 5, "a batch continues the stored log");
        assert_eq!(a.compacted_before().unwrap(), 0, "no gap, no boundary");

        let b = Arc::new(RedbStore::open(&dir.path().join("b.redb")).unwrap());
        batch(&b, all[1..].to_vec()).unwrap();
        assert_eq!(b.compacted_before().unwrap(), 2, "a gap at the first event");

        let c = Arc::new(RedbStore::open(&dir.path().join("c.redb")).unwrap());
        batch(&c, vec![all[0].clone(), all[2].clone(), all[4].clone()]).unwrap();
        assert_eq!(
            c.compacted_before().unwrap(),
            5,
            "the boundary is the last gap"
        );
    }

    /// A replica records its primary's compaction boundary: from then on its own store refuses
    /// time travel below it, as the primary does, and its readable history starts there.
    #[test]
    fn a_raised_compaction_boundary_is_refused_below_and_only_rises() {
        let dir = tempfile::tempdir().unwrap();
        let s = RedbStore::open(&dir.path().join("t.redb")).unwrap();
        for i in 0..6u64 {
            s.commit(pending(
                &format!("uid=u{i},dc=x"),
                EventKind::Added,
                10 + i,
                Some("m"),
            ))
            .unwrap();
        }
        assert_eq!(EntryStore::compacted_before(&s).unwrap(), 0);
        assert!(s.entries_at(2).is_ok());
        s.raise_compacted_before(4).unwrap();
        assert_eq!(EntryStore::compacted_before(&s).unwrap(), 4);
        assert!(
            s.entries_at(3).is_err(),
            "below the primary's boundary: refused"
        );
        assert!(s.entries_at(4).is_ok() && s.entries_at(6).is_ok());
        assert_eq!(s.first_seq().unwrap(), 4);
        s.raise_compacted_before(2).unwrap();
        assert_eq!(
            EntryStore::compacted_before(&s).unwrap(),
            4,
            "never lowered"
        );
        s.compact(5).unwrap();
        assert_eq!(
            EntryStore::compacted_before(&s).unwrap(),
            5,
            "compact and raise share it"
        );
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

    /// `compact` as 0.4.3 had it: the same removals, then a full rebuild of the derived tables.
    /// The oracle for the incremental version. `before` is not clamped: callers stay at or below
    /// head + 1. Unlike 0.4.3 it also writes `compacted_scanned`, so `assert_same` can compare it.
    impl RedbStore {
        fn compact_reference(&self, before: u64) -> Result<u64, StoreError> {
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
                            .range(prefix.as_str()..dn_event_key(dn, before).as_str())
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
            tx.open_table(META)
                .map_err(err)?
                .insert("compacted_scanned", before.to_string().as_str())
                .map_err(err)?;
            tx.commit().map_err(err)?;
            Ok(removed)
        }
    }

    /// Every row of every table except META: the exact derived state, byte for byte.
    fn dump(s: &RedbStore) -> Vec<(String, Vec<u8>)> {
        let tx = s.db.begin_read().unwrap();
        let mut out = Vec::new();
        for r in tx.open_table(EVENTS).unwrap().iter().unwrap() {
            let (k, v) = r.unwrap();
            out.push((format!("events {}", k.value()), v.value().to_vec()));
        }
        for r in tx.open_table(ENTRIES).unwrap().iter().unwrap() {
            let (k, v) = r.unwrap();
            out.push((format!("entries {}", k.value()), v.value().to_vec()));
        }
        for r in tx.open_table(TREE).unwrap().iter().unwrap() {
            let (k, v) = r.unwrap();
            out.push((format!("tree {}", k.value()), v.value().as_bytes().to_vec()));
        }
        for r in tx.open_table(INDEX).unwrap().iter().unwrap() {
            let (k, _) = r.unwrap();
            out.push((format!("index {}", k.value()), vec![]));
        }
        for r in tx.open_table(DN_EVENTS).unwrap().iter().unwrap() {
            let (k, _) = r.unwrap();
            out.push((format!("dn_events {}", k.value()), vec![]));
        }
        for r in tx.open_table(HINDEX).unwrap().iter().unwrap() {
            let (k, _) = r.unwrap();
            out.push((format!("hindex {}", k.value()), vec![]));
        }
        out
    }

    /// splitmix64: a small deterministic generator, so the property test needs no dependency.
    struct Rng(u64);

    impl Rng {
        fn pick(&mut self, n: u64) -> u64 {
            self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = self.0;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            (z ^ (z >> 31)) % n
        }
    }

    const POOL: usize = 7;

    fn pool_dn(i: usize) -> String {
        format!("uid=p{i},dc=x")
    }

    /// A random valid history over a small DN pool: adds, modifies, deletes, moves away, moves
    /// in, and re-adds of a DN that was deleted or moved away.
    fn random_history(seed: u64, len: usize) -> Vec<PendingEvent> {
        let mut rng = Rng(seed);
        let mut live = [false; POOL];
        let mails = ["a", "b", "c"];
        let mut out = Vec::with_capacity(len);
        for step in 0..len {
            let t = rng.pick(POOL as u64) as usize;
            let mail = mails[rng.pick(3) as usize];
            let at = step as u64 * 10 + rng.pick(10);
            let free: Vec<usize> = (0..POOL).filter(|&i| i != t && !live[i]).collect();
            let taken: Vec<usize> = (0..POOL).filter(|&i| i != t && live[i]).collect();
            let action = rng.pick(5);
            let ev = if live[t] {
                if action == 2 {
                    live[t] = false;
                    pending(&pool_dn(t), EventKind::Deleted, at, None)
                } else if action == 3 && !free.is_empty() {
                    let to = free[rng.pick(free.len() as u64) as usize];
                    live[t] = false;
                    live[to] = true;
                    let mut p = pending(&pool_dn(to), EventKind::Renamed, at, Some(mail));
                    p.from = Some(pool_dn(t));
                    p
                } else {
                    pending(&pool_dn(t), EventKind::Modified, at, Some(mail))
                }
            } else if action < 2 && !taken.is_empty() {
                let from = taken[rng.pick(taken.len() as u64) as usize];
                live[from] = false;
                live[t] = true;
                let mut p = pending(&pool_dn(t), EventKind::Renamed, at, Some(mail));
                p.from = Some(pool_dn(from));
                p
            } else {
                live[t] = true;
                pending(&pool_dn(t), EventKind::Added, at, Some(mail))
            };
            out.push(ev);
        }
        out
    }

    fn store_with(dir: &tempfile::TempDir, name: &str, evs: &[PendingEvent]) -> RedbStore {
        let s = RedbStore::open(&dir.path().join(name)).unwrap();
        if !evs.is_empty() {
            s.commit_batch(evs.to_vec()).unwrap();
        }
        s
    }

    /// Two stores must agree exactly: every derived row, and every answer from `before` on
    /// (entries_at, candidates_at for each mail value, history of each DN).
    fn assert_same(what: &str, a: &RedbStore, b: &RedbStore, before: u64) {
        assert_eq!(dump(a), dump(b), "{what}: derived rows differ");
        assert_eq!(
            a.compacted_scanned().unwrap(),
            b.compacted_scanned().unwrap(),
            "{what}: scan point"
        );
        assert_eq!(
            a.compacted_before().unwrap(),
            b.compacted_before().unwrap(),
            "{what}"
        );
        let head = a.head().unwrap();
        for s in before.min(head)..=head {
            assert_eq!(
                a.entries_at(s).unwrap(),
                b.entries_at(s).unwrap(),
                "{what}: entries_at({s})"
            );
            for m in ["a", "b", "c"] {
                let f = Filter::Equal("mail".into(), m.into());
                assert_eq!(
                    a.candidates_at(s, "", Scope::Sub, &f).unwrap(),
                    b.candidates_at(s, "", Scope::Sub, &f).unwrap(),
                    "{what}: candidates_at({s}, mail={m})"
                );
            }
        }
        for i in 0..POOL {
            let dn = pool_dn(i);
            let from_cut = |s: &RedbStore| -> Vec<String> {
                s.history(&dn)
                    .unwrap()
                    .into_iter()
                    .filter(|e| e.seq >= before)
                    .map(|e| serde_json::to_string(&e).unwrap())
                    .collect()
            };
            assert_eq!(
                from_cut(a),
                from_cut(b),
                "{what}: history of {dn} from {before}"
            );
        }
    }

    /// Property: for random histories and several cutoffs, the incremental `compact` leaves
    /// exactly the rows and answers of the 0.4.3 algorithm, and compacting in chunks ends in the
    /// same state as one compaction.
    /// Parameters: 40 histories, seeds 0x5EED_0000..0x5EED_0027, 20 to 139 events each; per
    /// history the cutoffs 1, head, head + 1 and three random cutoffs in 1..=head; per cutoff a
    /// chunked run with two random earlier cuts.
    #[test]
    fn incremental_compaction_matches_the_reference_on_random_histories() {
        let dir = tempfile::tempdir().unwrap();
        for h in 0..40u64 {
            let seed = 0x5EED_0000 + h;
            let evs = random_history(seed, 20 + (h as usize * 7) % 120);
            let head = evs.len() as u64;
            let mut cuts = vec![1, head, head + 1];
            let mut rng = Rng(seed ^ 0x00C0_FFEE);
            cuts.extend((0..3).map(|_| 1 + rng.pick(head)));
            cuts.sort_unstable();
            cuts.dedup();
            for before in cuts {
                let what = format!("seed {seed:#x}, head {head}, compact({before})");
                let reference = store_with(&dir, &format!("r{h}-{before}.redb"), &evs);
                let incremental = store_with(&dir, &format!("i{h}-{before}.redb"), &evs);
                let removed_ref = reference.compact_reference(before).unwrap();
                let removed = incremental.compact(before).unwrap();
                assert_eq!(removed, removed_ref, "{what}: events removed");
                assert_same(&what, &reference, &incremental, before);

                // The chunked runs are what reach the `older` loop of `compact`: the window's DNs
                // have last words below c1, which the second chunk must re-check.
                if before >= 3 {
                    let c1 = 1 + rng.pick(before - 2);
                    let c2 = c1 + 1 + rng.pick(before - 1 - c1);
                    let chunked = store_with(&dir, &format!("c{h}-{before}.redb"), &evs);
                    chunked.compact(c1).unwrap();
                    chunked.compact(c2).unwrap();
                    chunked.compact(before).unwrap();
                    assert_same(
                        &format!("{what}, chunks {c1},{c2}"),
                        &incremental,
                        &chunked,
                        before,
                    );
                }
            }
        }
    }

    /// A repeated or earlier `before` changes nothing and returns 0; `before` past the head is
    /// clamped to head + 1, and the store keeps working from there.
    #[test]
    fn compact_is_idempotent_and_clamps_before_to_the_head() {
        let dir = tempfile::tempdir().unwrap();
        let evs = random_history(7, 60);
        let head = evs.len() as u64;
        let s = store_with(&dir, "idem.redb", &evs);
        let first = s.compact(30).unwrap();
        assert!(first > 0, "the history has something to remove");
        let after_first = dump(&s);
        assert_eq!(s.compact(30).unwrap(), 0, "a retry is a no-op");
        assert_eq!(s.compact(20).unwrap(), 0, "an earlier cut is a no-op");
        assert_eq!(s.compact(0).unwrap(), 0);
        assert_eq!(dump(&s), after_first);
        assert_eq!(s.compacted_before().unwrap(), 30);

        // Past the head: clamped, so it equals compacting at head + 1 exactly.
        let far = store_with(&dir, "far.redb", &evs);
        let near = store_with(&dir, "near.redb", &evs);
        far.compact(head + 100).unwrap();
        near.compact(head + 1).unwrap();
        assert_eq!(dump(&far), dump(&near));
        assert_eq!(far.compacted_before().unwrap(), head + 1);
        // New events after a clamped compaction are answerable from their seq on; the clamp did
        // not leave a boundary above them.
        for i in 0..3 {
            far.commit(pending(
                &pool_dn(i),
                EventKind::Modified,
                9_999 + i as u64,
                Some("z"),
            ))
            .unwrap();
        }
        for s in head + 1..=head + 3 {
            assert!(far.entries_at(s).is_ok(), "entries_at({s}) after the clamp");
        }
        assert!(
            far.entries_at(head).is_err(),
            "history before the boundary is still refused"
        );
    }

    /// A boundary raised without compaction (a replica, a gapped import) does not stop the next
    /// compaction: it still scans everything below its cut, and it matches the reference.
    #[test]
    fn a_raised_boundary_does_not_change_what_the_next_compaction_keeps() {
        let dir = tempfile::tempdir().unwrap();
        let evs = random_history(11, 90);
        let reference = store_with(&dir, "raise-r.redb", &evs);
        let incremental = store_with(&dir, "raise-i.redb", &evs);
        for s in [&reference, &incremental] {
            s.raise_compacted_before(3).unwrap();
        }
        reference.compact_reference(6).unwrap();
        incremental.compact(6).unwrap();
        assert_same("after compact(6)", &reference, &incremental, 6);
        reference.compact_reference(10).unwrap();
        incremental.compact(10).unwrap();
        assert_same("after compact(10)", &reference, &incremental, 10);
    }

    /// A cut at or below a raised boundary still compacts: the boundary is only a promise about
    /// what is refused, not about what was scanned.
    #[test]
    fn a_cut_below_a_raised_boundary_still_compacts() {
        let dir = tempfile::tempdir().unwrap();
        let evs = random_history(23, 40);
        let reference = store_with(&dir, "below-r.redb", &evs);
        let incremental = store_with(&dir, "below-i.redb", &evs);
        for s in [&reference, &incremental] {
            s.raise_compacted_before(8).unwrap();
        }
        let removed = incremental.compact(5).unwrap();
        assert_eq!(
            removed,
            reference.compact_reference(5).unwrap(),
            "events removed"
        );
        assert!(removed > 0, "the history has something below 5 to remove");
        // Both refuse reads below the raised boundary, so the answers are compared from it on.
        assert_same("compact(5) after raise(8)", &reference, &incremental, 8);
        assert_eq!(
            incremental.compacted_before().unwrap(),
            8,
            "the boundary only rises"
        );
    }

    /// S1: a chain of windows (what the cluster's leader issues, one `Compact` each) leaves the
    /// same rows and answers as one cut at the chain's last value, and `compacted_scanned`
    /// follows every window.
    #[test]
    fn a_chain_of_windows_equals_one_cut() {
        let dir = tempfile::tempdir().unwrap();
        for h in 0..20u64 {
            let seed = 0xC0A7_0000 + h;
            let evs = random_history(seed, 30 + (h as usize * 11) % 100);
            let head = evs.len() as u64;
            let mut rng = Rng(seed ^ 0x51DE);
            let target = 1 + rng.pick(head + 1);
            let chained = store_with(&dir, &format!("chain{h}.redb"), &evs);
            while chained.compacted_scanned().unwrap() < target {
                let at = chained.compacted_scanned().unwrap();
                let cut = (at + 1 + rng.pick(7)).min(target);
                chained.compact(cut).unwrap();
                assert_eq!(
                    chained.compacted_scanned().unwrap(),
                    cut,
                    "seed {seed:#x}: the scan point follows the window"
                );
            }
            let single = store_with(&dir, &format!("single{h}.redb"), &evs);
            single.compact(target).unwrap();
            assert_same(
                &format!("seed {seed:#x}, windows to {target}"),
                &single,
                &chained,
                target,
            );
        }
    }

    /// S2: `compacted_scanned` is the last cut, a no-op leaves it alone, and it survives reopen.
    #[test]
    fn compacted_scanned_is_the_last_cut_and_survives_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let evs = random_history(31, 50);
        let s = store_with(&dir, "scan.redb", &evs);
        assert_eq!(s.compacted_scanned().unwrap(), 0, "never compacted");
        s.compact(20).unwrap();
        assert_eq!(s.compacted_scanned().unwrap(), 20);
        s.compact(10).unwrap();
        assert_eq!(
            s.compacted_scanned().unwrap(),
            20,
            "an earlier cut is a no-op"
        );
        s.raise_compacted_before(35).unwrap();
        assert_eq!(
            s.compacted_scanned().unwrap(),
            20,
            "a raised boundary is not a scan"
        );
        drop(s);
        let reopened = RedbStore::open(&dir.path().join("scan.redb")).unwrap();
        assert_eq!(reopened.compacted_scanned().unwrap(), 20, "after reopen");
    }

    /// S4: a copy of a compacted store, imported from its kept rows (the gaps make the import
    /// raise the boundary), is brought to the same scan point and boundary by steps of compact.
    #[test]
    fn imported_gaps_then_steps_reach_the_cut() {
        let dir = tempfile::tempdir().unwrap();
        let evs = random_history(47, 80);
        let cut = 40;
        let source = store_with(&dir, "src.redb", &evs);
        source.compact(cut).unwrap();
        let kept = source.events_after(0, usize::MAX).unwrap();
        assert!(
            kept.windows(2).any(|w| w[1].seq > w[0].seq + 1),
            "the kept rows have gaps"
        );
        let copy = RedbStore::open(&dir.path().join("copy.redb")).unwrap();
        copy.import_batch(&kept).unwrap();
        assert!(
            copy.compacted_before().unwrap() <= cut,
            "the import's gap is below the cut"
        );
        assert_eq!(copy.compacted_scanned().unwrap(), 0);
        let mut at = 0;
        while at < cut {
            at = (at + 3).min(cut);
            copy.compact(at).unwrap();
            assert_eq!(copy.compacted_scanned().unwrap(), at, "a step's scan point");
        }
        assert_eq!(
            copy.compacted_before().unwrap(),
            cut,
            "steps end at the cut"
        );
        assert_eq!(dump(&copy), dump(&source), "the same rows");
    }

    /// Timing, not a correctness check. Builds a 200k-event store (20k DNs, mostly modifies,
    /// some adds, deletes and moves), copies it, then times the 0.4.3 algorithm and the
    /// incremental one on identical copies: a first compaction at 90% of the head, then a
    /// follow-up at 92%. Run: `~/.cache/kyle-build.sh test --release -- --ignored --nocapture
    /// compact_timing`. Set TALAAN_BENCH_DIR to a disk path (the default temp dir may be tmpfs).
    #[test]
    #[ignore]
    fn compact_timing_on_a_large_store() {
        let root = std::env::var_os("TALAAN_BENCH_DIR")
            .map(std::path::PathBuf::from)
            .unwrap_or_else(std::env::temp_dir);
        let dir = tempfile::tempdir_in(&root).unwrap();
        let (a_path, b_path) = (dir.path().join("a.redb"), dir.path().join("b.redb"));
        let total: u64 = 200_000;
        {
            let s = RedbStore::open(&a_path).unwrap();
            let mut rng = Rng(42);
            let mut batch = Vec::new();
            for i in 0..total {
                let t = rng.pick(20_000) as usize;
                let at = i * 10;
                let mail = format!("m{}", rng.pick(1000));
                let ev = match rng.pick(20) {
                    0 => pending(&format!("uid=n{t},dc=x"), EventKind::Deleted, at, None),
                    1 => pending(
                        &format!("uid=n{t},dc=x"),
                        EventKind::Added,
                        at,
                        Some(mail.as_str()),
                    ),
                    2 => {
                        let mut p = pending(
                            &format!("uid=n{t},dc=x"),
                            EventKind::Renamed,
                            at,
                            Some(mail.as_str()),
                        );
                        p.from = Some(format!("uid=n{},dc=x", rng.pick(20_000)));
                        p
                    }
                    _ => pending(
                        &format!("uid=n{t},dc=x"),
                        EventKind::Modified,
                        at,
                        Some(mail.as_str()),
                    ),
                };
                batch.push(ev);
                if batch.len() == 5_000 {
                    s.commit_batch(std::mem::take(&mut batch)).unwrap();
                }
            }
            s.commit_batch(batch).unwrap();
            assert_eq!(s.head().unwrap(), total);
        }
        std::fs::copy(&a_path, &b_path).unwrap();
        let old = RedbStore::open(&a_path).unwrap();
        let new = RedbStore::open(&b_path).unwrap();
        for (label, cut) in [("90%", total * 90 / 100), ("92%", total * 92 / 100)] {
            let t = std::time::Instant::now();
            let removed_old = old.compact_reference(cut).unwrap();
            let old_ms = t.elapsed().as_millis();
            let t = std::time::Instant::now();
            let removed_new = new.compact(cut).unwrap();
            let new_ms = t.elapsed().as_millis();
            assert_eq!(removed_old, removed_new, "{label}");
            eprintln!(
                "compact_timing {label} cut={cut}: removed {removed_new}; reference {old_ms} ms, incremental {new_ms} ms"
            );
        }
        assert_eq!(
            old.events_after(0, usize::MAX).unwrap().len(),
            new.events_after(0, usize::MAX).unwrap().len()
        );
    }
}
