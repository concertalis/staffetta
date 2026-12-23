package staffetta

import (
	"slices"
	"strings"
)

// Descriptors returns one descriptor for each declared message, query or
// event, sorted by wire name. Handlers and subscribers keep registration
// order so an anonymous handler can be numbered deterministically.
func (b *Bus) Descriptors() []MessageDescriptor {
	if b == nil {
		return nil
	}
	order := make([]string, 0)
	byName := make(map[string]*MessageDescriptor)
	for _, entry := range b.entries {
		descriptor, ok := byName[entry.info.Name]
		if !ok {
			descriptor = &MessageDescriptor{
				Name:        entry.info.Name,
				Queue:       entry.info.Queue,
				Version:     entry.info.Version,
				Kind:        entry.info.Kind,
				MessageType: entry.info.MessageType,
				ResultType:  entry.info.ResultType,
			}
			byName[entry.info.Name] = descriptor
			order = append(order, entry.info.Name)
		}
		if descriptor.Source == (Source{}) && entry.source.File != "" {
			descriptor.Source = entry.source
		}
		switch entry.role {
		case roleRegister, roleSubscribe:
			descriptor.Handlers = append(descriptor.Handlers, HandlerDescriptor{
				Symbol: entry.symbol,
				Source: entry.source,
			})
		case roleDeclarePublisher:
			descriptor.Publishers = append(descriptor.Publishers, PublisherDescriptor{
				Symbol: entry.publisher,
				Source: entry.source,
			})
		case roleDeclare:
		}
	}
	out := make([]MessageDescriptor, 0, len(order))
	for _, name := range order {
		out = append(out, *byName[name])
	}
	slices.SortFunc(out, func(left, right MessageDescriptor) int {
		return strings.Compare(left.Name, right.Name)
	})
	return out
}
