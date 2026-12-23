# ADR 0001: The Staffetta public contract

- **Status:** Accepted
- **Date:** 2026-12-22
- **Deciders:** Phillarmonic Software
- **Scope:** the public API of `github.com/concertalis/staffetta` for v0.1.0
- **Sources:** ecosystem specification §7 (Staffetta), §2 (component table); governance threat model T4 (message poisoning); contracts ADR 0001

## Context

Staffetta gives the ecosystem typed commands, queries and local events with a
stable wire identity for each message. The first working code must make the
synchronous path usable without committing to transports, queues, workers,
retries, dead letters, SQL or an outbox. A contract is a value that names one
message type, its result type, a stable wire name and a schema version, and a
builder turns explicit registrations into one immutable bus.

Several requirements shape the design:

- **A contract is not just a pair of Go types.** Two commands can share the
  same message and result types but mean different things on the wire. The wire
  name and version belong to the contract, and a registration has to say which
  contract it implements.
- **Registration is static and explicit.** A process-local registry that can
  change after startup is a service locator. A builder collects registrations
  and `Build` returns a bus that cannot change, so the bus needs no locks and
  can report every problem in one pass.
- **A message is bounded input.** T4 names malformed, oversized and deeply
  nested payloads, a claimed version that does not match the decoder, and
  redacted diagnostics that still leak payload text. Envelope validation, a
  bounded codec and redacted formatting are part of the first contract rather
  than a transport concern.
- **Local publication is not delivery.** `Publish` calls subscribers in the
  caller's goroutine and stores nothing. The API and documentation must not
  imply durability or delivery guarantees until a transport provides them.

### Amendment to the specification example

The specification's §7 sketch calls `bus.Register[CreateUser, UserCreated](handler.Handle)`
with only the message and result types. That spelling cannot say which contract
is meant when two commands share the same types, and the specification also
requires explicit typed contracts with stable wire names and versions.

This ADR amends that example: **`Register` takes the contract value first**,
for example `builder.Register(CreateUserContract, handler.Handle)`. The other
`Bus` sketch call, `Dispatch(ctx, CreateUserContract, CreateUser{...})`,
already names the contract and stays as written. The compile probe in
`internal/probe` follows the amended spelling.

## Decision

### 1. Module and dependency budget

The module is `github.com/concertalis/staffetta`. The core package and its
`descriptor` subpackage import only the standard library in v0.1.0. The
component table allows `contracts` as an optional adapter dependency; it is not
imported by the core, and the descriptor package defines its own small wire
types instead. The core imports no other Concertalis module and nothing outside
the standard library. Generated code, SQL drivers and broker clients, when they
arrive, belong in separate adapter modules.

The module and command name, `staffetta`, is not a standard-library package
name. The package name is `staffetta`.

### 2. Contracts and the sealed `Definition`

A contract is created by `Command[M, R](name, version)`,
`Query[M, R](name, version)` or `Event[M](name, version)`. Constructing one
never fails and never panics, because contracts are normally package
variables. `Build` validates them and reports every problem at once.

`Definition` is the interface both `Contract[M, R]` and `EventContract[M]`
implement. It has exported read-only accessors (`Name`, `Version`, `Kind`,
`MessageType`, `ResultType`) and an unexported method, so no type outside the
package can implement it. `Builder.Declare` and `Builder.DeclarePublisher`
accept any `Definition`.

The wire name grammar is lowercase dot-separated segments such as
`users.create`: a segment starts with a lowercase letter and continues with
lowercase letters, digits or underscores. There are no colons: the redaction
pass in `intelligence` can mistake a colon for an assignment. A version below
1 is refused.

`Build` refuses:

- a name or version that does not satisfy the grammar above;
- the same name used with another kind, version, message type or result type;
- two handlers for one command or query;
- a nil handler or a nil/non-function publisher;
- an anonymous publisher function unless `HandlerSymbol` names it.

Declaring the same contract twice is fine. Multiple subscribers for one event
are fine, and subscribers run in registration order. The type names carried by
a contract come from the Go types `M` and `R`. Pointer and slice markers are
stripped when a message or result type becomes a graph type node, so `User`,
`*User`, `[]User` and `[]*User` share one type node; an empty struct produces
no type node.

### 3. Builder, immutable bus and registrations

`NewBuilder` returns an empty `Builder`. `Register`, `Subscribe`,
`Declare` and `DeclarePublisher` return a `*Registration`; `Origin(file,
line)` and `HandlerSymbol(symbol)` configure that registration and return it.
`Build` consumes the collected registrations and returns a `*Bus` that cannot
change afterwards. Calling `Build` does not leave shared mutable handler state
on the bus, so concurrent `Dispatch` and `Publish` calls need no mutex.

`Origin` records where a declaration was registered. It supplies the source
span on the message or event node (first non-zero origin in registration order)
and the evidence location `file:line` on the edges of that registration.
`HandlerSymbol` always wins over a symbol derived from the registered
function, including an explicit empty value. Handler and publisher symbols are
read from the function's code pointer and never by calling the function, in
the form `import/path.Func` or `import/path.Receiver.Method` used by
`intelligence`.

`Build` refuses a symbol with surrounding whitespace.

The builder has no codec, limit, ID source or clock options: the bus creates no
envelopes yet, so they would have no effect. `EnvelopeOptions` carries them for
envelope creation, and the transport handoff decides what the bus needs.

### 4. Dispatch and local publish

`Bus.Dispatch[M, R](ctx, contract, message)` calls the one registered handler
directly in the caller's goroutine and returns its typed result. A missing
handler returns `ErrNoHandler` whose text names the message. The handler's
error stays reachable through `errors.Is` and `errors.As`; the bus does not
rewrite or swallow it. A context that is already cancelled returns its error
and the handler is not called.

`Dispatch` with a contract whose name is registered but whose version, kind,
message type or result type differs is an error, not a panic. `Build` already
rejects conflicting contracts, so this is a runtime misuse guard for a caller
that constructs a new contract value with an existing name.

Both `Build` and the bus compare the Go types themselves, not the shortened
names the graph uses. `User` and `[]User`, or two `users.User` types from
different packages, are different contracts.

`Bus.Publish[M](ctx, eventContract, message)` calls every subscriber in
registration order in the caller's goroutine. One failure does not stop the
others, and the returned error joins all failures with `errors.Join`. No
subscriber is not an error. If the context is already cancelled before the
first subscriber, no subscriber is called and the context error is returned.
If it is cancelled during publication, the loop stops before the next
subscriber and the context error is included with any errors already returned.
A cancellation after the last subscriber is not an error, because every
subscriber ran.
The bus does not recover panics; a handler panic remains a panic rather than
being disguised as a normal error.

There are no priorities and no propagation rules. Those belong to a dedicated
events component.

**`Publish` is local and stores nothing.** If the process stops, an event is
lost. There is no delivery guarantee, no retry, no queue and no async receipt
in v0.1.0. `Dispatch` is synchronous only; asynchronous dispatch receipts and
workers arrive with transports.

### 5. Envelope, codec and bounds

An `Envelope` has `ID`, `Name`, `Version`, `CorrelationID`,
`CausationID`, `CreatedAt`, `Attempt`, `ContentType`, `TraceContext`,
`Headers` and `Payload`. IDs are `uuid.UUID` from the standard `uuid`
package. `Validate` checks every field structurally before any payload is
decoded: the ID is non-nil, the name follows the wire name grammar, the version
is at least 1, creation time is not zero, the attempt count is not negative,
the content type is set, header and trace-context keys are non-empty, and the
payload is present.

The codec is a `Codec` interface with `ContentType`, `Encode` and
`Decode`. `NewJSONCodec` is the default and uses `encoding/json/v2`.
`Limits` bounds `MaxPayloadBytes` (1 MiB by default) and `MaxDepth` (64
levels by default); both can be configured through `NewJSONCodec` or
`EnvelopeOptions.Limits`. The codec checks the payload size before decoding
and the JSON nesting depth before filling a Go value. Encoding also refuses a
payload over the configured size. `EnvelopeOptions.Limits.MaxPayloadBytes` also
bounds what a custom codec encodes; decoding limits and depth are the custom
codec's own responsibility.

`NewEnvelope` and `NewEventEnvelope` encode a message into an envelope,
setting the ID from the configured `IDSource`, the creation time from the
configured `Clock` (UTC), the content type from the codec and the name and
version from the contract. The initial attempt is 0. `CorrelationID` starts as
the envelope's own ID; the caller may set a different correlation, causation,
headers or trace context before dispatch. `DefaultEnvelopeOptions` uses the JSON
codec with default limits, `uuid.New` and `time.Now` in UTC. Replacing the ID
source and clock keeps envelope creation deterministic in tests.

`Decode` and `DecodeEvent` require the contract. After `Validate`, they
refuse an envelope whose content type does not match the codec, whose name does
not match the contract, or whose version does not match the contract. A version
is never guessed. Unknown JSON fields are ignored by the default codec so a
producer can add a field without breaking older consumers; a breaking payload
change requires a new version. Upcasters between versions are deferred to the
transport handoff, and are listed as a known limitation until then.

`Envelope.String`, `GoString` (used by `%#v`) and `LogValue` never show
payload bytes or header values, and `Format` gives every `fmt` verb, including
`%d` and `%x`, the same redacted form.
Validation and decoding errors never quote payload text either. Tests place a
marker string in both payload and headers and assert it is absent from every
rendered form and error.

### 6. Descriptors

The `descriptor` subpackage exports the declared message topology for
`intelligence`. `Export(messages []staffetta.MessageDescriptor) (Graph,
error)` returns a deterministic `Graph`, and `Graph.JSON()` renders the wire
document with `schema_version`, `revision`, `nodes` and `edges`; nodes carry
their source span. `Export` validates the messages and returns an error rather
than a partial graph. The same input yields the same bytes.

The node and edge vocabulary is:

| Node | ID |
|---|---|
| command or query | `message:<name>` |
| event | `event:<name>` |
| handler or subscriber | `handler:<symbol>` |
| message or result type | `dto:<package.Type>` |
| publisher | `symbol:<symbol>` |

| Edge | From | To |
|---|---|---|
| `handles` | message or event | handler |
| `accepts` | message or event | message type |
| `returns` | message | result type |
| `publishes` | publisher | message or event |

The version is not part of a node ID; one bus carries one version of each name,
and the version appears in edge evidence such as
`internal/users/bus.go:12 registers users.create v1`. Every edge is
`declared`: the registration declares the relationship, nothing proves the
function really publishes or handles the message. Evidence is never empty.
Only message and event nodes have a source span, and only when `Origin` set
it; handler, publisher and type nodes have an empty span because their
declaration site is not known. Shared handlers, publishers and types are one
node each and repeated edges collapse to one. An anonymous handler still gets a
node, `handler:anonymous/<message name>/<number>`, numbered from 1 for each
message in registration order, using no colon after the prefix so redaction
leaves the ID alone. `Declare` adds a message with no handler so the graph can
show that one is missing; `DeclarePublisher` declares its message too. No
`consumes` edges are exported; those come from workers.

### 7. API sketch for v0.1.0

Every exported identifier of the root package in the contract appears
below. `internal/probe` mirrors these signatures without importing the
implementation.

```go
package staffetta

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"time"
	"uuid"
)

var ErrNoHandler = errors.New("staffetta: no handler")

type Kind string

const (
	KindCommand Kind = "command"
	KindQuery   Kind = "query"
	KindEvent   Kind = "event"
)

type Definition interface {
	Name() string
	Version() int
	Kind() Kind
	MessageType() string
	ResultType() string
	definition() (message, result reflect.Type)
}

type Contract[M, R any] struct{ /* unexported fields */ }

func Command[M, R any](name string, version int) Contract[M, R]
func Query[M, R any](name string, version int) Contract[M, R]

func (c Contract[M, R]) Name() string
func (c Contract[M, R]) Version() int
func (c Contract[M, R]) Kind() Kind
func (c Contract[M, R]) MessageType() string
func (c Contract[M, R]) ResultType() string

type EventContract[M any] struct{ /* unexported fields */ }

func Event[M any](name string, version int) EventContract[M]

func (c EventContract[M]) Name() string
func (c EventContract[M]) Version() int
func (c EventContract[M]) Kind() Kind
func (c EventContract[M]) MessageType() string
func (c EventContract[M]) ResultType() string

type Source struct {
	File string
	Line int
}

type HandlerDescriptor struct {
	Symbol string
	Source Source
}

type PublisherDescriptor struct {
	Symbol string
	Source Source
}

type MessageDescriptor struct {
	Name        string
	Version     int
	Kind        Kind
	MessageType string
	ResultType  string
	Source      Source
	Handlers    []HandlerDescriptor
	Publishers  []PublisherDescriptor
}

type Registration struct{ /* unexported fields */ }

func (r *Registration) Origin(file string, line int) *Registration
func (r *Registration) HandlerSymbol(symbol string) *Registration

type Builder struct{ /* unexported fields */ }

func NewBuilder() *Builder
func (b *Builder) Register[M, R any](c Contract[M, R], h func(context.Context, M) (R, error)) *Registration
func (b *Builder) Subscribe[M any](c EventContract[M], h func(context.Context, M) error) *Registration
func (b *Builder) Declare(d Definition) *Registration
func (b *Builder) DeclarePublisher(d Definition, fn any) *Registration
func (b *Builder) Build() (*Bus, error)

type Bus struct{ /* unexported fields */ }

func (b *Bus) Dispatch[M, R any](ctx context.Context, c Contract[M, R], message M) (R, error)
func (b *Bus) Publish[M any](ctx context.Context, c EventContract[M], message M) error
func (b *Bus) Descriptors() []MessageDescriptor

type Envelope struct {
	ID            uuid.UUID
	Name          string
	Version       int
	CorrelationID uuid.UUID
	CausationID   uuid.UUID
	CreatedAt     time.Time
	Attempt       int
	ContentType   string
	TraceContext  map[string]string
	Headers       map[string]string
	Payload       []byte
}

func (e Envelope) Validate() error
func (e Envelope) String() string
func (e Envelope) GoString() string
func (e Envelope) Format(state fmt.State, verb rune)
func (e Envelope) LogValue() slog.Value

type Codec interface {
	ContentType() string
	Encode(value any) ([]byte, error)
	Decode(payload []byte, value any) error
}

type Limits struct {
	MaxPayloadBytes int
	MaxDepth        int
}

func DefaultLimits() Limits

type JSONCodec struct{ /* unexported fields */ }

func NewJSONCodec(limits Limits) *JSONCodec
func (c *JSONCodec) ContentType() string
func (c *JSONCodec) Encode(value any) ([]byte, error)
func (c *JSONCodec) Decode(payload []byte, value any) error

type IDSource func() uuid.UUID
type Clock func() time.Time

type EnvelopeOptions struct {
	Codec  Codec
	Limits Limits
	NewID  IDSource
	Now    Clock
}

func DefaultEnvelopeOptions() EnvelopeOptions
func NewEnvelope[M, R any](c Contract[M, R], message M, options EnvelopeOptions) (Envelope, error)
func NewEventEnvelope[M any](c EventContract[M], message M, options EnvelopeOptions) (Envelope, error)
func Decode[M, R any](e Envelope, c Contract[M, R], codec Codec) (M, error)
func DecodeEvent[M any](e Envelope, c EventContract[M], codec Codec) (M, error)
```

The descriptor subpackage exposes the wire types and the export entry points:

```go
package descriptor

import "github.com/concertalis/staffetta"

const SchemaVersion = 1

type SourceSpan struct {
	File        string
	StartLine   uint32
	StartColumn uint32
	EndLine     uint32
	EndColumn   uint32
}

type Node struct {
	SchemaVersion int
	ID            string
	Kind          string
	Name          string
	SourceSpan    SourceSpan
}

type Edge struct {
	From       string
	Kind       string
	To         string
	Confidence string
	Evidence   string
}

type Graph struct {
	SchemaVersion int
	Revision      string
	Nodes         []Node
	Edges         []Edge
}

func Export(messages []staffetta.MessageDescriptor) (Graph, error)
func (g Graph) JSON() ([]byte, error)
```

The revision is a deterministic content hash of the sorted nodes and edges, so
the same descriptor input produces the same revision and the same bytes.

### 8. Error model and non-goals

No constructor panics on input. Configuration mistakes are returned by `Build`
as one joined error naming every problem. A missing handler is
`ErrNoHandler`, tested with `errors.Is`. Handler errors are returned without
being flattened. A malformed envelope or a decode mismatch returns an error
without quoting payload text. A handler panic is not recovered.

Not in v0.1.0: transports, memory or SQL queues, workers, leases, retries, dead
letters, outbox/inbox, async delivery receipts, priorities, propagation rules,
upcasters and operator replay tools. `Publish` is process-local and stores
nothing; durable transports and at-least-once delivery are plans, not claims.

## Consequences

- The bus is immutable and lock-free after `Build`, and duplicate or
  incompatible registrations fail together before startup completes.
- Every message has a stable wire identity and version even when Go types are
  reused, and the descriptor export can be read by `intelligence` without
  running constructors or handlers.
- The envelope contract can be tested and fuzzed before any transport exists,
  and the default JSON codec ignores unknown fields while enforcing size and
  depth bounds.
- The specification's registration example is amended to name the contract.
- Local `Publish` makes no durability promise; the next handoff adds the
  in-memory transport and worker, and the SQL outbox waits for persistence.

## Choices accepted in review

1. `Register` takes the contract value (the amendment above).
2. Unknown JSON fields are ignored, and a breaking change needs a new version.
3. `Publish` calls every subscriber even when one fails and joins
   the errors, with no stopping or priority policy in this component.

## Dated amendment: transport and worker (accepted 2026-12-23)

The changes in [ADR 0002](0002-transport-and-worker.md) amend this contract
where they touch it:

- A contract can carry a queue with `OnQueue`, read with `Queue`; a query
  cannot have one. `Dispatch` and `Publish` stay local.
- `Send`, `SendEvent`, `NewSender` and the `Transport` interface,
  `Receipt`, `MessageInfoFrom`, `Bus.Process`, `Builder.Upcast`,
  `Permanent` and `IsPermanent` are added.
- `MessageDescriptor` gains `Queue`, `WorkerDescriptor` is added and
  `descriptor.Export` accepts workers after the messages. With workers, the
  graph carries declared `consumes` edges from handlers to their messages or
  events; without a worker it still has none.
- The non-goals in section 8 describe the state of the synchronous v0.1.0
  contract. ADR 0002 adds the memory transport, worker, retries, dead letters,
  upcasters and async receipts; SQL, outbox/inbox and brokers remain
  non-goals.
