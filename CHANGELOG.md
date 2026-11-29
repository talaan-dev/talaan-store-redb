# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions follow
[Semantic Versioning](https://semver.org/).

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
