package staffetta

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
)

// Source is the optional origin of a message declaration.
type Source struct {
	File string
	Line int
}

// HandlerDescriptor describes one registered handler or subscriber.
type HandlerDescriptor struct {
	Symbol string
	Source Source
}

// PublisherDescriptor describes one declared publisher.
type PublisherDescriptor struct {
	Symbol string
	Source Source
}

// MessageDescriptor describes one declared command, query or event.
type MessageDescriptor struct {
	Name        string
	Queue       string
	Kind        Kind
	MessageType string
	ResultType  string
	Source      Source
	Handlers    []HandlerDescriptor
	Publishers  []PublisherDescriptor
	Version     int
}

// WorkerDescriptor describes one worker and the queues it reads.
type WorkerDescriptor struct {
	Name   string
	Queues []string
}

// Registration configures the registration that returned it.
type Registration struct {
	file      string
	symbol    string
	line      int
	symbolSet bool
	originSet bool
}

// Origin records the file and line of the registration.
func (r *Registration) Origin(file string, line int) *Registration {
	if r == nil {
		return r
	}
	r.file, r.line = file, line
	r.originSet = true
	return r
}

// HandlerSymbol overrides the symbol derived from the registered function.
func (r *Registration) HandlerSymbol(symbol string) *Registration {
	if r == nil {
		return r
	}
	r.symbol = symbol
	r.symbolSet = true
	return r
}

type messageInfo struct {
	messageGo   reflect.Type
	resultGo    reflect.Type
	Name        string
	Queue       string
	MessageType string
	ResultType  string
	Kind        Kind
	Version     int
}

type registrationRole uint8

const (
	roleRegister registrationRole = iota
	roleSubscribe
	roleDeclare
	roleDeclarePublisher
)

type builderEntry struct {
	definition    Definition
	handler       any
	publisher     any
	registration  *Registration
	invoke        func(context.Context, any) error
	decode        func([]byte, Codec) (any, error)
	info          messageInfo
	role          registrationRole
	nilDefinition bool
}

type busEntry struct {
	handler   any
	publisher string
	info      messageInfo
	symbol    string
	source    Source
	role      registrationRole
	hasSource bool
}

// Builder collects registrations and produces an immutable Bus.
type Builder struct {
	entries []builderEntry
	upcasts []upcastEntry
}

// NewBuilder returns an empty builder.
func NewBuilder() *Builder {
	return &Builder{}
}

// Register adds a handler for a command or query contract.
func (b *Builder) Register[M, R any](c Contract[M, R], h func(context.Context, M) (R, error)) *Registration {
	registration := &Registration{}
	if b == nil {
		return registration
	}
	entry := builderEntry{
		definition:   c,
		registration: registration,
		info:         describe(c),
		role:         roleRegister,
		decode:       decodeMessage[M],
	}
	if h != nil {
		entry.handler = h
		entry.invoke = func(ctx context.Context, message any) error {
			typed, ok := typedMessage[M](message)
			if !ok {
				return errors.New("staffetta: handler message type mismatch")
			}
			_, err := h(ctx, typed)
			return err
		}
	}
	b.entries = append(b.entries, entry)
	return registration
}

// Subscribe adds a subscriber for an event contract.
func (b *Builder) Subscribe[M any](c EventContract[M], h func(context.Context, M) error) *Registration {
	registration := &Registration{}
	if b == nil {
		return registration
	}
	entry := builderEntry{
		definition:   c,
		registration: registration,
		info:         describe(c),
		role:         roleSubscribe,
		decode:       decodeMessage[M],
	}
	if h != nil {
		entry.handler = h
		entry.invoke = func(ctx context.Context, message any) error {
			typed, ok := typedMessage[M](message)
			if !ok {
				return errors.New("staffetta: subscriber message type mismatch")
			}
			return h(ctx, typed)
		}
	}
	b.entries = append(b.entries, entry)
	return registration
}

// Declare declares a message without a handler.
func (b *Builder) Declare(d Definition) *Registration {
	registration := &Registration{}
	if b == nil {
		return registration
	}
	info, ok := infoFromDefinition(d)
	entry := builderEntry{
		definition:    d,
		registration:  registration,
		info:          info,
		role:          roleDeclare,
		nilDefinition: !ok,
	}
	b.entries = append(b.entries, entry)
	return registration
}

// DeclarePublisher declares a message and the function that publishes it.
func (b *Builder) DeclarePublisher(d Definition, fn any) *Registration {
	registration := &Registration{}
	if b == nil {
		return registration
	}
	info, ok := infoFromDefinition(d)
	entry := builderEntry{
		definition:    d,
		publisher:     fn,
		registration:  registration,
		info:          info,
		role:          roleDeclarePublisher,
		nilDefinition: !ok,
	}
	b.entries = append(b.entries, entry)
	return registration
}

func describe(d Definition) messageInfo {
	message, result := d.definition()
	return messageInfo{
		messageGo:   message,
		resultGo:    result,
		Name:        d.Name(),
		Queue:       d.Queue(),
		Version:     d.Version(),
		Kind:        d.Kind(),
		MessageType: d.MessageType(),
		ResultType:  d.ResultType(),
	}
}

func infoFromDefinition(d Definition) (messageInfo, bool) {
	if d == nil {
		return messageInfo{}, false
	}
	value := reflect.ValueOf(d)
	if value.Kind() == reflect.Pointer && value.IsNil() {
		return messageInfo{}, false
	}
	return describe(d), true
}

// Bus dispatches synchronous messages and publishes local events.
type Bus struct {
	process map[string]*processGroup
	entries []busEntry
}

// Build returns an immutable bus.
func (b *Builder) Build() (*Bus, error) {
	if b == nil {
		return nil, errors.New("staffetta: nil builder")
	}
	var problems []error
	declared := make(map[string]messageInfo)
	handlerCount := make(map[string]int)
	groups := make(map[string]*processGroup)
	entries := make([]busEntry, 0, len(b.entries))
	for index, pending := range b.entries {
		label := fmt.Sprintf("registration %d", index+1)
		if pending.nilDefinition {
			problems = append(problems, fmt.Errorf("%s: definition is nil", label))
			continue
		}
		info := pending.info
		if pending.info.Name != "" {
			label = fmt.Sprintf("message %q", pending.info.Name)
		}
		validInfo := true
		if !validWireName(info.Name) {
			problems = append(problems, fmt.Errorf("%s: invalid wire name", label))
			validInfo = false
		}
		if info.Version < 1 {
			problems = append(problems, fmt.Errorf("%s: version must be at least 1", label))
			validInfo = false
		}
		if info.Kind != KindCommand && info.Kind != KindQuery && info.Kind != KindEvent {
			problems = append(problems, fmt.Errorf("%s: invalid kind %q", label, info.Kind))
			validInfo = false
		}
		if info.Queue != "" && !validWireName(info.Queue) {
			problems = append(problems, fmt.Errorf("%s: invalid queue name", label))
			validInfo = false
		}
		if info.Kind == KindQuery && info.Queue != "" {
			problems = append(problems, fmt.Errorf("%s: query cannot have a queue", label))
			validInfo = false
		}
		if validInfo {
			if existing, ok := declared[info.Name]; ok {
				if existing != info {
					if existing.Kind == info.Kind && existing.Version == info.Version &&
						existing.MessageType == info.MessageType && existing.ResultType == info.ResultType &&
						existing.messageGo == info.messageGo && existing.resultGo == info.resultGo && existing.Queue != info.Queue {
						problems = append(problems, fmt.Errorf("%s: conflicts with another declaration queue %q", label, info.Queue))
					} else {
						problems = append(problems, fmt.Errorf("%s: conflicts with another declaration", label))
					}
				}
			} else {
				declared[info.Name] = info
				groups[info.Name] = &processGroup{info: info}
			}
			if pending.role == roleRegister || pending.role == roleSubscribe {
				group := groups[info.Name]
				if group != nil {
					if group.decode == nil {
						group.decode = pending.decode
					}
					if pending.invoke != nil {
						group.handlers = append(group.handlers, pending.invoke)
					}
				}
			}
		}

		registration := pending.registration
		if registration == nil {
			registration = &Registration{}
		}
		record := busEntry{
			info:   info,
			role:   pending.role,
			source: sourceFromRegistration(registration),
		}
		if registration.originSet && strings.TrimSpace(registration.file) != "" && registration.line > 0 {
			record.hasSource = true
		}
		if registration.symbolSet && registration.symbol != strings.TrimSpace(registration.symbol) {
			problems = append(problems, fmt.Errorf("%s: symbol %q has surrounding whitespace", label, registration.symbol))
			continue
		}
		switch pending.role {
		case roleRegister:
			if pending.handler == nil {
				problems = append(problems, fmt.Errorf("%s: nil handler", label))
				continue
			}
			record.handler = pending.handler
			record.symbol = registrationSymbol(registration, pending.handler)
			if validInfo && (info.Kind == KindCommand || info.Kind == KindQuery) {
				handlerCount[info.Name]++
				if handlerCount[info.Name] > 1 {
					problems = append(problems, fmt.Errorf("%s: two handlers for one command or query", label))
				}
			}
		case roleSubscribe:
			if pending.handler == nil {
				problems = append(problems, fmt.Errorf("%s: nil handler", label))
				continue
			}
			record.handler = pending.handler
			record.symbol = registrationSymbol(registration, pending.handler)
		case roleDeclare:
		case roleDeclarePublisher:
			symbol, err := publisherSymbol(registration, pending.publisher)
			if err != nil {
				problems = append(problems, fmt.Errorf("%s: %w", label, err))
				continue
			}
			record.publisher = symbol
			record.symbol = symbol
		}
		entries = append(entries, record)
	}
	plans := b.buildUpcastPlans(&problems, declared)
	if len(problems) > 0 {
		return nil, errors.Join(problems...)
	}
	for name, versions := range plans {
		if group := groups[name]; group != nil {
			group.upcasts = versions
		}
	}
	return &Bus{entries: entries, process: groups}, nil
}

func sourceFromRegistration(registration *Registration) Source {
	if registration == nil || !registration.originSet {
		return Source{}
	}
	if strings.TrimSpace(registration.file) == "" || registration.line <= 0 {
		return Source{}
	}
	return Source{File: registration.file, Line: registration.line}
}

func registrationSymbol(registration *Registration, handler any) string {
	if registration != nil && registration.symbolSet {
		return registration.symbol
	}
	return symbolNameFromFunction(handler)
}

func publisherSymbol(registration *Registration, fn any) (string, error) {
	if fn == nil {
		return "", errors.New("nil publisher")
	}
	value := reflect.ValueOf(fn)
	if !value.IsValid() || value.Kind() != reflect.Func || value.IsNil() {
		return "", errors.New("publisher is not a non-nil function")
	}
	if registration != nil && registration.symbolSet {
		if registration.symbol == "" {
			return "", errors.New("publisher symbol must not be empty")
		}
		return registration.symbol, nil
	}
	symbol := symbolNameFromFunction(fn)
	if symbol == "" {
		return "", errors.New("publisher is anonymous; name it with HandlerSymbol")
	}
	return symbol, nil
}
