# talaan-store-redb

Event-sourced Talaan store on redb.

Part of [Talaan](https://github.com/talaan-dev/talaan), a lightweight LDAPv3 + SCIM directory server with a full
change history. An `EntryStore` on [redb](https://github.com/cberner/redb): an append-only event log plus the current entries, written together in one ACID transaction. It also rebuilds any past state for time-travel reads and imports backups.

```toml
[dependencies]
talaan-store-redb = { git = "https://github.com/talaan-dev/talaan-store-redb", tag = "v0.2.0" }
```

License: Apache-2.0
