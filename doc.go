// Package staffetta provides typed command, query and event contracts, a
// bounded envelope and JSON codec, synchronous dispatch and local publish, and
// queued sending over a Publisher or Transport.
//
// Bus.Process validates and decodes an envelope and runs its handler or
// subscribers. The memory subpackage is a process-local Transport; sqlqueue
// (unreleased after v0.1.0) is a durable transport and transactional outbox in
// the application's SQLite or PostgreSQL database; worker runs deliveries with
// leases, retries and dead letters; descriptor exports a declared message
// topology; conformance checks a Transport adapter.
//
// A message can run more than once, so handlers must be safe to repeat.
// sqlqueue.FirstTime records processed keys in the same database so a repeated
// delivery can skip that handler's changes; side effects outside that database
// can still happen twice. The memory transport loses everything when the
// process stops. There is no broker adapter, relay or command-line program, and
// exactly-once delivery is not promised.
package staffetta
