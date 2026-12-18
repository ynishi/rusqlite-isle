# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

### Changed

### Deprecated

### Removed

### Fixed

### Security

## [0.7.0] - 2026-12-18

New track: `rusqlite 0.43` / `libsqlite3-sys 0.40` / SQLite 3.54.1. The
public API and the feature set are unchanged from 0.6.0, and no source file
moved. The tracked `rusqlite` version and the MSRV are what differ.

### Security

- **The bundled SQLite is no longer one affected by RUSTSEC-2026-0459**
  (CVE-2026-119375): opening a database together with a `-wal` file of a
  different page size could return uninitialized page-cache memory. It is
  fixed in SQLite 3.54.0; the 0.6 track bundles 3.53.2 and every track below
  it is older still. Consumers who cannot move should link a system SQLite
  of 3.54.0 or newer with `default-features = false`.

### Changed

- `rusqlite` dependency from `0.40` to `0.43`.
- **The MSRV is 1.89**, up from 1.77. `rusqlite` 0.43 declares it.

## [0.6.0] - 2026-09-10

New track: `rusqlite 0.40` / `libsqlite3-sys 0.38` / SQLite 3.53.2. The
public API and the feature set are unchanged from 0.5.1 — only the tracked
`rusqlite` version differs, and no source file moved.

### Security

- **The bundled SQLite is no longer one affected by the WAL-reset
  corruption bug.** Two connections on one WAL-mode database, in separate
  threads or processes, writing or checkpointing at the same instant can
  corrupt the file. That is precisely the arrangement `IslePool` and the
  `wal` preset exist to serve, so this crate's own use case sits inside the
  trigger. The bug is present in every SQLite from 3.7.0 (2010) through
  3.51.2 and fixed in 3.51.3; the 0.5 track bundles 3.50.2 and every track
  below it is older still. Consumers on `0.5`, `0.3` or `0.2` who cannot
  move should link a system SQLite of 3.51.3 or newer with
  `default-features = false`.

### Changed

- `rusqlite` dependency from `0.37` to `0.40`. The same stable API subset
  is used as on every other track, so nothing in `src/` changed.

## [0.5.1] - 2026-09-04

Current track: `rusqlite 0.37` / `libsqlite3-sys 0.35`.

### Added

- `bundled` feature, **enabled by default**, forwarding to
  `rusqlite/bundled`. Consumers linking the system SQLite can now opt out
  with `default-features = false`; in 0.5.0 and earlier `bundled` was
  hard-wired into the `rusqlite` dependency with no way to disable it.

### Changed

- README documents the track selection matrix (0.5 / 0.3 / 0.2 against
  their rusqlite and libsqlite3-sys clusters) and the feature flags.
  0.2.1 and 0.3.1 carry the same source as this release.

## [0.3.1] - 2026-09-04

Maintenance release on the `rusqlite 0.32` / `libsqlite3-sys 0.30` track.
Identical to 0.2.1 apart from the tracked `rusqlite` version.

### Added

- The 0.5.0 concurrency API, backported unchanged: `IsleBuilder::wal` /
  `AsyncIsleBuilder::wal`, `Isle::call_write` / `AsyncIsle::call_write`,
  `Isle::call_retry` / `AsyncIsle::call_retry` with `RetryPolicy`, and
  `IsleError::is_busy()`.
- `bundled` feature, **enabled by default**, forwarding to
  `rusqlite/bundled`; opt out with `default-features = false` to link the
  system SQLite.

## [0.2.1] - 2026-09-04

Maintenance release on the `rusqlite 0.31` / `libsqlite3-sys 0.28` track,
for consumers that cannot move off that cluster (`links = "sqlite3"` allows
only one `libsqlite3-sys` major version per build graph).

### Added

- The 0.5.0 concurrency API, backported unchanged: `IsleBuilder::wal` /
  `AsyncIsleBuilder::wal`, `Isle::call_write` / `AsyncIsle::call_write`,
  `Isle::call_retry` / `AsyncIsle::call_retry` with `RetryPolicy`, and
  `IsleError::is_busy()`. The source is identical to 0.5.0 — only the
  tracked `rusqlite` version differs. See the version matrix in the README.
- `bundled` feature, **enabled by default**, forwarding to
  `rusqlite/bundled`. Consumers linking the system SQLite can now opt out
  with `default-features = false`; previously `bundled` was hard-wired and
  there was no way to disable it.

## [0.5.0] - 2026-09-04

### Added

- Concurrency support for multi-connection access to one database file
  (Retry / WAL / write-lock discipline):
  - `IsleBuilder::wal(busy_timeout)` / `AsyncIsleBuilder::wal` — WAL
    preset applied at open time (`journal_mode=WAL`,
    `synchronous=NORMAL`, `sqlite3_busy_timeout`), before `init` runs.
    In-memory databases stay in `memory` journal mode (SQLite
    limitation), other settings still apply.
  - `Isle::call_write` / `AsyncIsle::call_write` — run a closure inside
    a `BEGIN IMMEDIATE` transaction that takes the write lock up front,
    avoiding the deferred-upgrade path that returns `SQLITE_BUSY`
    without consulting the busy timeout. Commits on `Ok`, rolls back on
    `Err`.
  - `Isle::call_retry` / `AsyncIsle::call_retry` with `RetryPolicy` —
    exponential-backoff retry (default 3 retries, 50 ms doubling up to
    1 s) applied only when `IsleError::is_busy()`; every other error
    returns immediately. The async variant sleeps via
    `tokio::time::sleep` and never blocks the executor.
  - `IsleError::is_busy()` — distinguishes retryable `SQLITE_BUSY`
    (cross-connection contention) from non-retryable errors such as
    `SQLITE_LOCKED`.
- True parallel writes (`BEGIN CONCURRENT`) remain out of scope: they
  require an experimental SQLite branch; SQLite serializes writers, and
  the isle's single-writer thread matches that model directly.

## [0.4.0] - 2026-07-05

### Changed

- Bump `rusqlite` dependency from `0.32` to `0.37` for the
  `libsqlite3-sys 0.35` ecosystem (latest release, e.g.
  `outline-mcp-rmcp 0.10`). Same stable API subset — no public API
  changes. Consumers on older `rusqlite` clusters should pin
  `rusqlite-isle = "0.2"` (0.31) or `"0.3"` (0.32).

## [0.3.0] - 2026-07-05

### Changed

- Bump `rusqlite` dependency from `0.31` to `0.32` for the
  `libsqlite3-sys 0.30` ecosystem (e.g. `journal-mcp-core`). Same
  stable API subset (`Connection`, `Error`, `ErrorCode`,
  `InterruptHandle`, `OpenFlags`, `Transaction`) — no public API
  changes. Consumers on the `rusqlite 0.31` cluster should stay on
  `rusqlite-isle = "0.2"`.

## [0.2.0] - 2026-07-05

### Changed

- Downgrade `rusqlite` dependency from `0.37` to `0.31` to restore
  co-existence with downstream crates still on the `rusqlite 0.31` /
  `libsqlite3-sys 0.28` ecosystem (e.g. `agent-block-core 0.30`). Only
  a stable subset of `rusqlite` API (`Connection`, `Error`, `ErrorCode`,
  `InterruptHandle`, `OpenFlags`, `Transaction`) is used, so no public
  API changes in `rusqlite-isle` itself. See
  [#1](https://github.com/ynishi/rusqlite-isle/issues/1) for the
  `libsqlite3-sys` `links = "sqlite3"` conflict rationale.

## [0.1.0] - 2026-07-04

### Added

- `Isle` — synchronous handle to a `rusqlite::Connection` confined to a
  dedicated thread: `spawn` / `open_in_memory` / `call` / `call_timeout` /
  `try_call` / `spawn_call` / `shutdown`, plus `IsleBuilder` (channel
  capacity, thread name, `busy_timeout`, open flags).
- `Task<T>` — cancellable pending result for the sync API
  (`wait` / `cancel` / `try_recv` / `cancel_token`).
- `CancelToken` — two-stage cancellation: queued jobs are dropped before
  execution; running statements are interrupted via
  `rusqlite::InterruptHandle` (`sqlite3_interrupt`), with
  `SQLITE_INTERRUPT` normalized back to `Cancelled` / `Timeout`.
- `IsleError` — `Sqlite` / `Cancelled` / `Timeout` / `Closed` /
  `QueueFull` / `Panicked`; job panics are caught with `catch_unwind`
  and followed by a `SELECT 1` health check (failing check closes the
  isle).
- `tokio` feature: `AsyncIsle` (cloneable handle) + `AsyncIsleBuilder` +
  `AsyncIsleDriver` (`shutdown().await` = drain + join,
  `shutdown_now()` = abort) over a bounded tokio mpsc channel, and
  `AsyncTask<T>` (implements `Future`, **drop = cancel**, opt out via
  `detach()`).
- `pool` feature: `IslePool` — lazy checkout/return pool of isles
  (`checkout` / `try_checkout` / `checkout_timeout` / `active` / `idle`
  / `shutdown`) with the `PooledIsle` RAII guard, intended for
  WAL-style 1-writer / N-reader arrangements.
