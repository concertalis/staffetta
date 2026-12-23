# Changelog

All notable changes to Staffetta are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and this project adheres
to [Semantic Versioning](https://semver.org/).

## [Unreleased]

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
