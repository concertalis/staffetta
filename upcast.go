package staffetta

import (
	"errors"
	"fmt"
	"reflect"
	"slices"
)

type upcastEntry struct {
	fromType    reflect.Type
	toType      reflect.Type
	decode      func([]byte, Codec) (any, error)
	convert     func(any) (any, error)
	name        string
	fromVersion int
	nilFunc     bool
}

// Upcast registers a converter from one message version to the next. With
// several converters a payload goes through the chain and then to the
// handler. Build checks the chain; a converter's error is a decode failure.
// Origin has no effect on an upcaster, so Upcast returns nothing.
func (b *Builder) Upcast[From, To any](name string, fromVersion int, fn func(From) (To, error)) {
	if b == nil {
		return
	}
	entry := upcastEntry{
		name:        name,
		fromVersion: fromVersion,
		fromType:    reflect.TypeFor[From](),
		toType:      reflect.TypeFor[To](),
		decode:      decodeMessage[From],
		nilFunc:     fn == nil,
	}
	if fn != nil {
		entry.convert = func(message any) (any, error) {
			typed, ok := typedMessage[From](message)
			if !ok {
				return nil, errors.New("staffetta: upcast message type mismatch")
			}
			return fn(typed)
		}
	}
	b.upcasts = append(b.upcasts, entry)
}

func (b *Builder) buildUpcastPlans(problems *[]error, declared map[string]messageInfo) map[string]map[int]func([]byte, Codec) (any, error) {
	plans := make(map[string]map[int]func([]byte, Codec) (any, error))
	if len(b.upcasts) == 0 {
		return plans
	}
	byName := make(map[string][]upcastEntry)
	names := make([]string, 0)
	for _, entry := range b.upcasts {
		if _, exists := byName[entry.name]; !exists {
			names = append(names, entry.name)
		}
		byName[entry.name] = append(byName[entry.name], entry)
	}
	slices.Sort(names)
	for _, name := range names {
		entries := byName[name]
		info, declaredOK := declared[name]
		valid := true
		if !declaredOK {
			*problems = append(*problems, fmt.Errorf("upcast for message %q: message is not declared", name))
			valid = false
		}
		seen := make(map[int]struct{}, len(entries))
		for _, entry := range entries {
			if !validWireName(name) {
				*problems = append(*problems, fmt.Errorf("upcast for message %q: invalid message name", name))
				valid = false
			}
			if entry.fromVersion < 1 {
				*problems = append(*problems, fmt.Errorf("upcast for message %q from version %d must be at least 1", name, entry.fromVersion))
				valid = false
			}
			if entry.nilFunc {
				*problems = append(*problems, fmt.Errorf("upcast for message %q from version %d has a nil function", name, entry.fromVersion))
				valid = false
			}
			if _, duplicate := seen[entry.fromVersion]; duplicate {
				*problems = append(*problems, fmt.Errorf("upcast for message %q has more than one converter from version %d", name, entry.fromVersion))
				valid = false
			}
			seen[entry.fromVersion] = struct{}{}
			if declaredOK && entry.fromVersion >= info.Version {
				*problems = append(*problems, fmt.Errorf("upcast for message %q converts version %d, which is not below the registered version %d", name, entry.fromVersion, info.Version))
				valid = false
			}
		}
		if !declaredOK || !valid {
			continue
		}
		sorted := slices.Clone(entries)
		slices.SortFunc(sorted, func(left, right upcastEntry) int {
			if left.fromVersion < right.fromVersion {
				return -1
			}
			if left.fromVersion > right.fromVersion {
				return 1
			}
			return 0
		})
		start := sorted[0].fromVersion
		for index, entry := range sorted {
			want := start + index
			if entry.fromVersion != want {
				*problems = append(*problems, fmt.Errorf("upcast chain for message %q has a gap before version %d", name, want))
				valid = false
				break
			}
		}
		if valid && sorted[len(sorted)-1].fromVersion != info.Version-1 {
			*problems = append(*problems, fmt.Errorf("upcast chain for message %q stops at version %d before the registered version %d", name, sorted[len(sorted)-1].fromVersion, info.Version))
			valid = false
		}
		if valid {
			for index, entry := range sorted {
				if index > 0 && sorted[index-1].toType != entry.fromType {
					*problems = append(*problems, fmt.Errorf("upcast for message %q from version %d does not match the previous converter's type", name, entry.fromVersion))
					valid = false
				}
			}
			last := sorted[len(sorted)-1]
			if last.toType != info.messageGo {
				*problems = append(*problems, fmt.Errorf("last upcast for message %q produces %s, want the registered message type", name, last.toType))
				valid = false
			}
		}
		if !valid {
			continue
		}
		namePlans := make(map[int]func([]byte, Codec) (any, error), len(sorted))
		for startIndex := range sorted {
			first := sorted[startIndex]
			chain := sorted[startIndex:]
			namePlans[first.fromVersion] = func(payload []byte, codec Codec) (any, error) {
				value, err := first.decode(payload, codec)
				if err != nil {
					return nil, err
				}
				for _, step := range chain {
					converted, convertErr := step.convert(value)
					if convertErr != nil {
						return nil, fmt.Errorf("%w: upcast conversion failed", ErrDecode)
					}
					value = converted
				}
				return value, nil
			}
		}
		plans[name] = namePlans
	}
	return plans
}
