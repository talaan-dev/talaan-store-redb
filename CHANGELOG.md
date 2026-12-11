# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions follow
[Semantic Versioning](https://semver.org/).

## [Unreleased]

## [0.4.5] - 2026-12-12

### Changed
- An as-of read (`candidates_at`, `entries_at`) stops once its deadline has passed while it replays the log, not only
  after the replay has finished. The new `candidates_at_until` and `entries_at_until` take the deadline and return
  `None` when the replay was cut short. Requires talaan-core 0.4.24 or later, which provides those methods.

## [0.4.4] - 2026-12-12

### Added
- `RedbStore::compacted_scanned()`: the sequence the last `compact` scanned to (0 if never compacted). It moves
  only in `compact`, so a caller can cut history in windows and know where the next window starts.

### Changed
- LAYOUT 4. The index keys are the canonical form of each value under its attribute's matching rule (talaan-core
  `matching`), and the query side uses the same form, so the index never returns fewer entries than a scan. The
  first start of this release rebuilds the index, in one write transaction before the listener opens. The rebuild
  decodes one entry at a time instead of holding every entry in memory. Stored entries and events are not changed.
- Upgrade: the first start rebuilds the index. Measured once each on WSL, on a 50 000-entry store (142 MB file): the streamed rebuild took 34.4 s with a peak RSS of 204 MB; the LAYOUT 3 rebuild (the path a rollback takes) took 27.0 s with a peak RSS of 305 MB, above the 256 MiB limit in the design. A rollback therefore rebuilds with the old code past the memory gate; plan for it, or roll back to a file written by LAYOUT 3 instead.
- The index signature includes a fingerprint of the matching rules, so a talaan-core rule change rebuilds the index even when LAYOUT is unchanged. The fingerprint samples each rule on a fixed set of probe values (canonical and prefix forms), so a change those probes do not show is not caught. `open_with` rejects secret attributes (`userPassword` and its options) as index attributes.
- Depends on talaan-core 0.4.23, which provides the matching module. Ship the two together: the index keys follow its matching rules.
- `compact(before)` is incremental: it scans only the events since the previous compaction (plus the last word
  before it of each DN they touch) and deletes only the removed rows. It no longer rebuilds every table, so the
  present state is not rewritten. It stays one write transaction, with the same answers from `before` on.
- Performance, measured twice on one 200k-event store (160k events removed, WSL2, shared machine): the first large
  cut is slower, about 2x (1.1 s before, 2.3 s now), because deleting rows costs more than rebuilding the kept
  ones. Follow-up cuts are faster (0.5 s before, 0.2 s now). The cost now follows the window since the last cut,
  not the whole log.
- `compact(before)` with `before` at or below the point the last compaction scanned to changes nothing and returns
  0, so a retry is safe. A boundary raised by `raise_compacted_before` does not count: a cut below it still
  compacts.

### Fixed
- `compact(before)` with `before` above head + 1 is clamped to head + 1. Before, the boundary could be set past the
  log, and events appended later below it were refused.

### Security
- Updated serde_json to 1.0.157, which fixes RUSTSEC-2026-0649 and RUSTSEC-2026-0650.

## [0.4.3] - 2026-12-04

### Added
- `import_batch` (talaan-core 0.4.19's `EntryStore`) stores a batch of events in one write transaction: the
  batch is stored whole or not at all, including any compaction boundary that a gap in its sequence numbers
  sets. This release only provides the method: Raft snapshot install and replica sync still import one event at
  a time until their own later releases switch to it, so 0.4.3 alone doesn't make them safe to interrupt.

### Changed
- talaan-core 0.4.19 (was 0.4.18).

## [0.4.2] - 2026-12-04

### Added
- `compacted_before()` and `raise_compacted_before(seq)` (talaan-core 0.4.18's `EntryStore`): a primary reports
  where compaction cut its history, and a replica records it, so its own store refuses time travel below that point
  and starts its readable history there, as the primary does (`history()` still returns the kept events, on both).
  The boundary only ever rises; `compact` uses the same one.

### Changed
- talaan-core 0.4.18 (was 0.4.15).

### Fixed
- **`compact` kept too little history.** For an entry that changed again after the cutoff, compaction removed the
  events that described it at the cutoff, so time travel between the cutoff and the entry's next change could omit
  the entry, or show it as it was earlier (for an entry renamed before the cutoff), without an error. Compaction now
  keeps each entry's state at the cutoff; every answer from the cutoff on is the same as before compacting (tested
  for every cutoff). History already lost by an earlier `talaan compact` can only be recovered from a backup made
  before it.

## [0.4.1] - 2026-12-04

### Changed
- `first_seq()` returns the compaction point after `talaan compact`, so time travel and the web UI's time scrubber
  (`Directory::timeline`) start where the history is whole. Each entry's last event is kept, so before this the
  oldest kept event could be older than that point. talaan-core's `EntryStore` has had the method since 0.4.5, with
  that default.
- talaan-core 0.4.15 (was 0.4.0).

## [0.4.0] - 2026-11-30

### Changed
- Follow talaan-core 0.4.0 (subschema, computed operational attributes, nested groups, migrated password hashes).

## [0.3.0] - 2026-11-30

### Added
- `candidates_at`: time-travel searches use the historical index (`hindex`), including `memberOf` as it was.
- `compact(before)` removes old history and keeps each DN's newest event: a live entry's full state, or the
  delete or move that ended it. `compacted_before()`; time travel to the removed past fails with `compacted:`
  (the present is always answered).
- `import` accepts a strictly increasing log with gaps (a compacted source), and records a gap as compacted, so a
  copy refuses the past it never received instead of answering from part of it.

### Changed
- rust-version 1.90; publishing retries only while a dependency is not indexed yet.

### Fixed (found before release)
- A replica that was behind when its primary was compacted could keep entries whose delete had been removed.
  Deletes and moves are now kept as the DN's last word, and a test catches a behind replica up across the
  compacted range.

## [0.2.0] - 2026-11-29

### Changes
- Attribute index, subtree (tree) index, per-DN event index and historical index; searches and time travel no longer scan.
- Query planning for =, initial substrings, presence, AND (selective clauses first) and OR.
- `commit_batch` writes several events in one transaction; event times never go backwards (binary search for "as of a time").
- Indexes are rebuilt automatically when the layout or the indexed attributes change (`open_with`).
- Renames move the projection, indexes and history.

## [0.1.1] - 2026-11-29

### Changed
- Follow talaan-core 0.1.1.

## [0.1.0] - 2026-11-29

### Added
- First release, split out of the Talaan workspace.
