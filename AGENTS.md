# AGENTS.md — Staffetta

Typed commands, queries and events with explicit contracts, bounded envelopes, queues, an in-memory transport and a worker that exports consumer edges.

## Where things are

- Specification: ecosystem specification §7. It is the design authority until ADRs in this repo supersede it.
- Plan: Omniclank project `concertalis-staffetta`, plan `staffetta-v1`. Cross-repo sequencing lives in the umbrella plan `initiative-v1` in project `concertalis-documentation`.
- Foundation: applied by the scaffold task. `.drun/spec.drun` is the task list, `docs/` is the Zensical site and `docs/adr/` holds the ADRs. `SCAFFOLDING.md` records how the skeleton was made.
- ADRs: `docs/adr/0001-public-contract.md` (accepted) and `docs/adr/0002-transport-and-worker.md` (accepted) cover the root package, `descriptor`, `memory`, `conformance` and `worker`.

## Rules

- Allowed direct ecosystem dependencies: none. Optional adapters (`contracts`) live in separate modules.
- Never import `github.com/concertalis/concertalis` (the distribution).
- Explicit constructor injection, no global service locator, no hidden I/O, standard library first.
- Runtime reflection only where justified and documented; prefer static analysis and generated code.
- Never present runtime behavior as statically proven.
- Go 1.27 minimum. Verify every API against the installed toolchain before relying on it.
- Do not push, tag or publish a release without the maintainer's explicit approval.
- Public contracts consumed by other repos change only through an ADR in `docs/adr/`.
- Never promise exactly-once delivery. A message can run more than once, so handlers must be safe to repeat. The memory transport loses everything when the process stops. The unreleased `sqlqueue` package gives a durable SQL queue, transactional outbox and `FirstTime` processed keys per consumer in the application's same database; side effects outside that database can still repeat.
- The root package and every subpackage import only the standard library. `memory` is process-local; `sqlqueue` takes the application's own `*sql.DB` and never imports a driver or Persistence. Tests that need drivers live in the test-only module `internal/sqltest`.
- There is no CLI program or `cmd/` directory yet; the CLI stays unimplemented until it has a command.

<!-- scaffold-go-project:agents:start -->
# Staffetta agent guide

Project-specific guidance for coding agents working in this repository. The
managed sections below this block are maintained by Repertoire; edit the guidance
here, not those blocks.

## Verify your work

- Run `xdrun ci` after finishing an implementation to confirm formatting, static
  analysis, linting, tests, build, security, and the docs build all pass.

## Navigate with the knowledge graph

- Prefer `graphify query` to explore the codebase instead of blindly grepping.
  The graph resolves symbols and relationships far faster than a text scan.
- After finishing an implementation, run `graphify update .` so the knowledge
  graph stays current for the next change.

## Architecture

- Prefer small, maintainable files over monolithic walls of code; large files are
  painful to evolve when fixing features later.
- Separate concerns by domain. Keep each package and file focused on one
  responsibility so `staffetta` stays easy to navigate and extend.
<!-- scaffold-go-project:agents:end -->

<!-- repertoire:drun:agents:drun-guidance:start -->
## drun

Load and follow the installed `drun` skill whenever drun, xdrun, or any `.drun`
path appears — `.drun/spec.drun`, `.drun/scripts/...`, an `xdrun` command, a
task in a drun spec — and whenever the request is phrased as adding, changing,
or running a repository task, whatever the task itself does. Load it before
editing automation or suggesting commands, not after. It covers how to add and
change tasks and how a task's step should run.

Drun is the language (files end in `.drun`); `xdrun` is the CLI that runs it.
Run tasks with `xdrun <task>`, never `drun <task>`.
<!-- repertoire:drun:agents:drun-guidance:end -->
<!-- repertoire:graphify:agents:agents-guidance:start -->
## graphify

This repository uses Graphify. For codebase questions, load and follow the installed `graphify` skill when `graphify-out/graph.json` exists. When the user invokes `/graphify`, load that skill first.
<!-- repertoire:graphify:agents:agents-guidance:end -->
