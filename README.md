# talaan-store-redb

Event-sourced Talaan store on redb.

Part of [Talaan](https://github.com/talaan-dev/talaan), a lightweight LDAPv3 + SCIM directory server with a full
change history. An `EntryStore` on [redb](https://github.com/cberner/redb): an append-only event log plus the current entries, written together in one ACID transaction. It also rebuilds any past state for time-travel reads and imports backups.

Event-sourced store on redb: indexes, a subtree index and a historical index for time travel; `compact(before)` drops old history and keeps each entry's last change.

Docs: https://talaan-dev.github.io/docs/

```toml
[dependencies]
talaan-store-redb = "0.4"
```

License: Apache-2.0
