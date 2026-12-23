// Package staffetta provides typed command, query and event contracts, a
// bounded envelope and JSON codec, synchronous dispatch and local publish, and
// queued sending over a Transport.
//
// Bus.Process validates and decodes an envelope and runs its handler or
// subscribers. The memory subpackage is a process-local Transport; worker
// runs deliveries with leases, retries and dead letters; descriptor exports a
// declared message topology; conformance checks a Transport adapter.
//
// A message can run more than once, so handlers must be safe to repeat.
// Nothing here recognises duplicates for a handler. The memory transport loses
// everything when the process stops, so v0.1.0 has no durable transport.
// There is no SQL transport, outbox, inbox, broker adapter or command-line
// program, and exactly-once delivery is not promised.
package staffetta
