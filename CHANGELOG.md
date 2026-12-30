# Changelog

All notable changes to Staffetta are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and this project adheres
to [Semantic Versioning](https://semver.org/).

## [Unreleased]

## [0.2.1] - 2026-12-30

### Fixed

- `Bus.Publish` now reports a permanent failure only when every failed subscriber does. A queued handler that returns a mix of temporary and permanent subscriber failures can now retry instead of going straight to dead letters. A retry may run subscribers that already succeeded.
- SQL queues quarantine negative stored attempts and non-integer SQLite visibility times as `invalid_envelope` without consuming an attempt. Apply the updated schema to keep SQLite damage checks indexed.
- Memory receivers wake when a lease is shortened. `Extend` replaces the expiry with the transport's current time plus the requested duration, and conformance checks that an already waiting receiver sees the new expiry.
- `descriptor` and the SQL test suite compile for `linux/386`. CI now checks that target.
- `Bus.Process` delivers a decoded nil interface to handlers and subscribers, including through an upcast chain.
- The PostgreSQL serializable handler example now uses a PostgreSQL placeholder. Worker and queue name errors include valid examples.

### Changed

- Workers finish jobs already claimed when shutdown began, including jobs with only one allowed attempt. These jobs run within the shutdown grace period.
- The examples guide distinguishes the root module's examples from those in the separate SQL test module.

### Added

- Regression coverage for trace-context isolation across deliveries and preservation of the incoming wire identity after an upcast.

## [0.2.0] - 2026-12-24

### Added

- `sqlqueue`: a durable `Transport` and transactional outbox in the
  application's SQLite or PostgreSQL database. `sqlqueue.New`, `Queue.In`,
  `Queue.Schema`, `Queue.CreateSchema`, `Queue.FirstTime`, `Queue.ForgetProcessed`,
  `Queue.Counts`, `Queue.DeadLetters` and `Queue.ReplayDeadLetters`; database
  clock for delays and leases, protected claims that never lose a message on
  cancellation, damaged rows dead-lettered as `invalid_envelope`, and schema
  creation safe across concurrent starters (PostgreSQL advisory lock). It
  imports only the standard library.
- The root `Publisher` interface. `Sender` and `NewSender` now take a
  `Publisher`, which lets `queue.In(tx)` send inside an application transaction.
- Test-only module `internal/sqltest` requiring Persistence and its SQLite and
  PostgreSQL adapters at v0.1.0, with real-database conformance, outbox,
  processed-key, operator, conflict-retry and secret-redaction tests, plus
  runnable examples.
- `xdrun test:postgres`, module-wide `vet`, `lint`, `test`, `build` and
  `security` scripts covering the root module and `internal/sqltest`, and a
  Linux `verify-postgres` CI job.
- ADR 0003 (SQL queue and outbox), Amendment 3 to ADR 0002 for the `NewSender`
  parameter change, and the SQL queue guide.

### Changed

- `NewSender` parameter type changed from `Transport` to `Publisher`. Every
  `Transport` is a `Publisher`, so existing calls compile unchanged; `Sender`
  itself behaves as before for existing transports.
- Drun checks and the CI cache key now cover every module and every `go.sum`.

## [0.1.0] - 2026-12-23

### Added

- Typed `Command`, `Query` and `Event` contracts with wire name and version
  validation, queues on contracts, an immutable `Builder` and `Bus`, and
  `Build` reporting every registration problem at once.
- Bounded `Envelope` and JSON v2 `Codec`: configurable payload and nesting
  limits, redacted formatting and logs, and payload-free errors.
- Synchronous `Bus.Dispatch` and local `Bus.Publish` with ordered subscribers,
  joined errors and context cancellation.
- `Sender.Send` and `Sender.SendEvent` with receipts, headers, trace context,
  delays, correlation and causation through `MessageInfoFrom`.
- The `Transport` interface and process-local `memory` adapter with bounded
  messages and payloads, message copies, leases, attempts, delayed delivery,
  duplicate ID refusal, dead letters, counts and explicit dead-letter replay.
- The importable `conformance` package covering the transport contract across
  queues, leases, attempts, message contents, repeated IDs, delays, dead
  letters, cancellation, closing, concurrent receivers and payload limits.
- `Bus.Process` with distinct `ErrInvalidEnvelope`, `ErrDecode`,
  `ErrUnknownMessage` and `ErrNoHandler` failures, and typed `Builder.Upcast`
  version conversion chains.
- `worker.New` and `Worker.Run` with bounded concurrency, fair queue turns,
  lease renewal, timeout cancellation, lease-loss handling, retry backoff,
  maximum attempts, dead letters, panic and `runtime.Goexit` isolation,
  graceful and forced shutdown, `Permanent`/`IsPermanent`, `PanicError` and
  payload-free observations.
- `descriptor.Export` producing a deterministic declared graph of messages,
  events, handlers, DTOs and symbols, including worker `consumes` edges.
- Runnable examples for the public API, worker, memory dead letters and
  descriptor export.

A message can run more than once, so handlers must be safe to repeat. Nothing
recognises duplicates for a handler yet. The memory transport loses everything
when the process stops, so v0.1.0 has no durable transport; `Bus.Publish` is
local and stores nothing. SQL transport, outbox, inbox, broker adapters, queue
pause, ordering keys and CLI commands are not implemented yet. Exactly-once
delivery is never promised.
