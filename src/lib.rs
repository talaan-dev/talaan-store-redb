//! Event-sourced store on redb: an append-only log plus the current entries,
//! updated together in one ACID transaction.

use redb::{Database, ReadableDatabase, ReadableTable, ReadableTableMetadata, TableDefinition};
use std::path::Path;
use talaan_core::domain::{dn, event::replay};
use talaan_core::{DirectoryEvent, Entry, EntryStore, PendingEvent, StoreError};

/// seq -> JSON DirectoryEvent
const EVENTS: TableDefinition<u64, &[u8]> = TableDefinition::new("events");
/// normalised DN -> JSON Entry
const ENTRIES: TableDefinition<&str, &[u8]> = TableDefinition::new("entries");

pub struct RedbStore {
    db: Database,
}

fn err(e: impl std::fmt::Display) -> StoreError {
    StoreError(e.to_string())
}

fn decode<T: serde::de::DeserializeOwned>(b: &[u8]) -> Result<T, StoreError> {
    serde_json::from_slice(b).map_err(err)
}

impl RedbStore {
    pub fn open(path: &Path) -> Result<Self, StoreError> {
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir).map_err(err)?;
        }
        let db = Database::create(path).map_err(err)?;
        let tx = db.begin_write().map_err(err)?;
        tx.open_table(EVENTS).map_err(err)?;
        tx.open_table(ENTRIES).map_err(err)?;
        tx.commit().map_err(err)?;
        Ok(Self { db })
    }

    fn scan_events(
        &self,
        mut keep: impl FnMut(&DirectoryEvent) -> bool,
        stop_after: u64,
    ) -> Result<Vec<DirectoryEvent>, StoreError> {
        let tx = self.db.begin_read().map_err(err)?;
        let t = tx.open_table(EVENTS).map_err(err)?;
        let mut out = Vec::new();
        for row in t.range(1..=stop_after).map_err(err)? {
            let (_, v) = row.map_err(err)?;
            let ev: DirectoryEvent = decode(v.value())?;
            if keep(&ev) {
                out.push(ev);
            }
        }
        Ok(out)
    }
}

impl RedbStore {
    /// Append an event from a backup, keeping its sequence number, time and actor.
    /// Sequence numbers must continue the log without gaps.
    pub fn import(&self, ev: &DirectoryEvent) -> Result<(), StoreError> {
        let tx = self.db.begin_write().map_err(err)?;
        {
            let mut events = tx.open_table(EVENTS).map_err(err)?;
            let last = events
                .last()
                .map_err(err)?
                .map(|(k, _)| k.value())
                .unwrap_or(0);
            if ev.seq != last + 1 {
                return Err(StoreError(format!(
                    "backup is not contiguous: expected seq {}, got {}",
                    last + 1,
                    ev.seq
                )));
            }
            events
                .insert(ev.seq, serde_json::to_vec(ev).map_err(err)?.as_slice())
                .map_err(err)?;
            let mut entries = tx.open_table(ENTRIES).map_err(err)?;
            match &ev.entry {
                Some(e) => {
                    entries
                        .insert(
                            ev.dn.as_str(),
                            serde_json::to_vec(e).map_err(err)?.as_slice(),
                        )
                        .map_err(err)?;
                }
                None => {
                    entries.remove(ev.dn.as_str()).map_err(err)?;
                }
            }
        }
        tx.commit().map_err(err)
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

    fn has_children(&self, parent: &str) -> Result<bool, StoreError> {
        let tx = self.db.begin_read().map_err(err)?;
        let t = tx.open_table(ENTRIES).map_err(err)?;
        for r in t.iter().map_err(err)? {
            let (k, _) = r.map_err(err)?;
            if dn::parent(k.value()) == Some(parent) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn commit(&self, p: PendingEvent) -> Result<DirectoryEvent, StoreError> {
        let tx = self.db.begin_write().map_err(err)?;
        let ev;
        {
            let mut events = tx.open_table(EVENTS).map_err(err)?;
            let seq = events
                .last()
                .map_err(err)?
                .map(|(k, _)| k.value())
                .unwrap_or(0)
                + 1;
            ev = DirectoryEvent {
                seq,
                at_ms: p.at_ms,
                actor: p.actor,
                dn: p.dn,
                kind: p.kind,
                entry: p.entry,
            };
            events
                .insert(seq, serde_json::to_vec(&ev).map_err(err)?.as_slice())
                .map_err(err)?;
            let mut entries = tx.open_table(ENTRIES).map_err(err)?;
            match &ev.entry {
                Some(e) => {
                    entries
                        .insert(
                            ev.dn.as_str(),
                            serde_json::to_vec(e).map_err(err)?.as_slice(),
                        )
                        .map_err(err)?;
                }
                None => {
                    entries.remove(ev.dn.as_str()).map_err(err)?;
                }
            }
        }
        tx.commit().map_err(err)?;
        Ok(ev)
    }

    fn head(&self) -> Result<u64, StoreError> {
        let tx = self.db.begin_read().map_err(err)?;
        let t = tx.open_table(EVENTS).map_err(err)?;
        Ok(t.last().map_err(err)?.map(|(k, _)| k.value()).unwrap_or(0))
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
        // Events are appended in time order, so the last one not after `at_ms` wins.
        let mut seq = 0;
        self.scan_events(
            |e| {
                if e.at_ms <= at_ms {
                    seq = e.seq;
                }
                false
            },
            u64::MAX,
        )?;
        Ok(seq)
    }

    fn entries_at(&self, seq: u64) -> Result<Vec<Entry>, StoreError> {
        // shortcut: replays from the start; add periodic snapshots when logs get long.
        let events = self.scan_events(|_| true, seq)?;
        Ok(replay(&events).into_values().collect())
    }

    fn history(&self, target: &str) -> Result<Vec<DirectoryEvent>, StoreError> {
        // shortcut: full log scan; add a dn -> seq index when logs get long.
        self.scan_events(|e| e.dn == target, u64::MAX)
    }

    fn count(&self) -> Result<u64, StoreError> {
        let tx = self.db.begin_read().map_err(err)?;
        tx.open_table(ENTRIES).map_err(err)?.len().map_err(err)
    }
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
            entry: mail.map(|m| Entry::new(dn).with("mail", &[m])),
        }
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
        let then = s.entries_at(2).unwrap();
        assert_eq!(then.len(), 2);
        assert!(then.iter().any(|e| e.first("mail") == Some("1")));
        assert_eq!(s.history("uid=a,dc=x").unwrap().len(), 3);
        assert_eq!(s.events_after(2, 10).unwrap().len(), 2);

        // Restore into a fresh store keeps everything, and refuses gaps.
        let s2 = RedbStore::open(&dir.path().join("r.redb")).unwrap();
        let all = s.events_after(0, 100).unwrap();
        assert!(s2.import(&all[1]).is_err());
        for ev in &all[..3] {
            s2.import(ev).unwrap();
        }
        assert_eq!(s2.head().unwrap(), 3);
        assert_eq!(
            s2.get("uid=a,dc=x").unwrap().unwrap().first("mail"),
            Some("2")
        );
    }
}
