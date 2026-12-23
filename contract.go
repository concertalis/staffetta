package staffetta

import (
	"reflect"
	"strings"
)

// Kind names a message kind.
type Kind string

// The three contract kinds staffetta handles synchronously.
const (
	KindCommand Kind = "command"
	KindQuery   Kind = "query"
	KindEvent   Kind = "event"
)

// Definition is the sealed interface both contract types implement.
type Definition interface {
	Name() string
	Version() int
	Kind() Kind
	MessageType() string
	ResultType() string
	Queue() string
	definition() (message, result reflect.Type)
}

// Contract is a typed command or query contract.
type Contract[M, R any] struct {
	resultType  string
	messageType string
	name        string
	queue       string
	kind        Kind
	version     int
}

// Command builds a command contract.
func Command[M, R any](name string, version int) Contract[M, R] {
	return Contract[M, R]{
		name:        name,
		version:     version,
		kind:        KindCommand,
		messageType: typeName[M](),
		resultType:  typeName[R](),
	}
}

// Query builds a query contract.
func Query[M, R any](name string, version int) Contract[M, R] {
	return Contract[M, R]{
		name:        name,
		version:     version,
		kind:        KindQuery,
		messageType: typeName[M](),
		resultType:  typeName[R](),
	}
}

// Name returns the stable wire name.
func (c Contract[M, R]) Name() string { return c.name }

// Version returns the schema version.
func (c Contract[M, R]) Version() int { return c.version }

// Kind returns command or query.
func (c Contract[M, R]) Kind() Kind { return c.kind }

// MessageType returns the normalized name of the message type.
func (c Contract[M, R]) MessageType() string { return c.messageType }

// ResultType returns the normalized name of the result type.
func (c Contract[M, R]) ResultType() string { return c.resultType }

// Queue returns the queue the contract is sent to, or empty.
func (c Contract[M, R]) Queue() string { return c.queue }

// OnQueue returns a copy of the contract with the given queue.
func (c Contract[M, R]) OnQueue(queue string) Contract[M, R] {
	c.queue = queue
	return c
}

// definition returns the Go types, which Build and the bus compare. The type
// names are only for the graph: different types can share one name.
func (Contract[M, R]) definition() (message, result reflect.Type) {
	return reflect.TypeFor[M](), reflect.TypeFor[R]()
}

// EventContract is a typed event contract.
type EventContract[M any] struct {
	messageType string
	name        string
	queue       string
	version     int
}

// Event builds an event contract.
func Event[M any](name string, version int) EventContract[M] {
	return EventContract[M]{
		name:        name,
		version:     version,
		messageType: typeName[M](),
	}
}

// Name returns the stable wire name.
func (c EventContract[M]) Name() string { return c.name }

// Version returns the schema version.
func (c EventContract[M]) Version() int { return c.version }

// Kind returns event.
func (c EventContract[M]) Kind() Kind { return KindEvent }

// MessageType returns the normalized name of the event message type.
func (c EventContract[M]) MessageType() string { return c.messageType }

// ResultType is empty for an event.
func (c EventContract[M]) ResultType() string { return "" }

// Queue returns the queue the event is sent to, or empty.
func (c EventContract[M]) Queue() string { return c.queue }

// OnQueue returns a copy of the event contract with the given queue.
func (c EventContract[M]) OnQueue(queue string) EventContract[M] {
	c.queue = queue
	return c
}

func (EventContract[M]) definition() (message, result reflect.Type) {
	return reflect.TypeFor[M](), nil
}

func typeName[T any]() string {
	t := reflect.TypeFor[T]()
	for t.Kind() == reflect.Pointer || t.Kind() == reflect.Slice {
		t = t.Elem()
	}
	if t.Kind() == reflect.Struct && t.NumField() == 0 {
		return ""
	}
	return t.String()
}

func validWireName(name string) bool {
	if name == "" || strings.TrimSpace(name) != name {
		return false
	}
	for segment := range strings.SplitSeq(name, ".") {
		if !validWireSegment(segment) {
			return false
		}
	}
	return true
}

func validWireSegment(segment string) bool {
	if segment == "" || segment[0] < 'a' || segment[0] > 'z' {
		return false
	}
	for index := 1; index < len(segment); index++ {
		letter := segment[index]
		if (letter < 'a' || letter > 'z') && (letter < '0' || letter > '9') && letter != '_' {
			return false
		}
	}
	return true
}
