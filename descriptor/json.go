package descriptor

import (
	"bytes"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"strings"
)

// JSON renders the graph as one ordered object with schema_version, revision,
// nodes and edges. Two renders of the same graph produce the same bytes.
func (g Graph) JSON() ([]byte, error) {
	if err := g.validate(); err != nil {
		return nil, err
	}
	var buffer bytes.Buffer
	encoder := jsontext.NewEncoder(&buffer, jsontext.WithIndent("  "))
	if err := encoder.WriteToken(jsontext.BeginObject); err != nil {
		return nil, fmt.Errorf("descriptor: render graph: %w", err)
	}
	if err := writeIntField(encoder, "schema_version", int64(g.SchemaVersion)); err != nil {
		return nil, err
	}
	if err := writeStringField(encoder, "revision", g.Revision); err != nil {
		return nil, err
	}
	if err := encoder.WriteToken(jsontext.String("nodes")); err != nil {
		return nil, fmt.Errorf("descriptor: render graph: %w", err)
	}
	if err := encoder.WriteToken(jsontext.BeginArray); err != nil {
		return nil, fmt.Errorf("descriptor: render graph: %w", err)
	}
	for _, node := range g.Nodes {
		if err := writeNode(encoder, node); err != nil {
			return nil, err
		}
	}
	if err := encoder.WriteToken(jsontext.EndArray); err != nil {
		return nil, fmt.Errorf("descriptor: render graph: %w", err)
	}
	if err := encoder.WriteToken(jsontext.String("edges")); err != nil {
		return nil, fmt.Errorf("descriptor: render graph: %w", err)
	}
	if err := encoder.WriteToken(jsontext.BeginArray); err != nil {
		return nil, fmt.Errorf("descriptor: render graph: %w", err)
	}
	for _, edge := range g.Edges {
		if err := writeEdge(encoder, edge); err != nil {
			return nil, err
		}
	}
	if err := encoder.WriteToken(jsontext.EndArray); err != nil {
		return nil, fmt.Errorf("descriptor: render graph: %w", err)
	}
	if err := encoder.WriteToken(jsontext.EndObject); err != nil {
		return nil, fmt.Errorf("descriptor: render graph: %w", err)
	}
	buffer.WriteByte('\n')
	return buffer.Bytes(), nil
}

func writeNode(encoder *jsontext.Encoder, node Node) error {
	if err := encoder.WriteToken(jsontext.BeginObject); err != nil {
		return fmt.Errorf("descriptor: render graph: %w", err)
	}
	fields := []struct {
		value string
		name  string
	}{
		{node.ID, "id"},
		{node.Kind, "kind"},
		{node.Name, "name"},
	}
	for _, field := range fields {
		if err := writeStringField(encoder, field.name, field.value); err != nil {
			return err
		}
	}
	if err := writeIntField(encoder, "schema_version", int64(node.SchemaVersion)); err != nil {
		return err
	}
	if err := encoder.WriteToken(jsontext.String("source_span")); err != nil {
		return fmt.Errorf("descriptor: render graph: %w", err)
	}
	if err := encoder.WriteToken(jsontext.BeginObject); err != nil {
		return fmt.Errorf("descriptor: render graph: %w", err)
	}
	spanStrings := []struct {
		value string
		name  string
	}{{node.SourceSpan.File, "file"}}
	for _, field := range spanStrings {
		if err := writeStringField(encoder, field.name, field.value); err != nil {
			return err
		}
	}
	spanInts := []struct {
		name  string
		value int64
	}{
		{"start_line", int64(node.SourceSpan.StartLine)},
		{"start_column", int64(node.SourceSpan.StartColumn)},
		{"end_line", int64(node.SourceSpan.EndLine)},
		{"end_column", int64(node.SourceSpan.EndColumn)},
	}
	for _, field := range spanInts {
		if err := writeIntField(encoder, field.name, field.value); err != nil {
			return err
		}
	}
	if err := encoder.WriteToken(jsontext.EndObject); err != nil {
		return fmt.Errorf("descriptor: render graph: %w", err)
	}
	if err := encoder.WriteToken(jsontext.EndObject); err != nil {
		return fmt.Errorf("descriptor: render graph: %w", err)
	}
	return nil
}

func writeEdge(encoder *jsontext.Encoder, edge Edge) error {
	if err := encoder.WriteToken(jsontext.BeginObject); err != nil {
		return fmt.Errorf("descriptor: render graph: %w", err)
	}
	fields := []struct {
		value string
		name  string
	}{
		{edge.From, "from"},
		{edge.Kind, "kind"},
		{edge.To, "to"},
		{edge.Confidence, "confidence"},
		{edge.Evidence, "evidence"},
	}
	for _, field := range fields {
		if err := writeStringField(encoder, field.name, field.value); err != nil {
			return err
		}
	}
	if err := encoder.WriteToken(jsontext.EndObject); err != nil {
		return fmt.Errorf("descriptor: render graph: %w", err)
	}
	return nil
}

func writeStringField(encoder *jsontext.Encoder, name, value string) error {
	if err := encoder.WriteToken(jsontext.String(name)); err != nil {
		return fmt.Errorf("descriptor: render graph: %w", err)
	}
	if err := encoder.WriteToken(jsontext.String(value)); err != nil {
		return fmt.Errorf("descriptor: render graph: %w", err)
	}
	return nil
}

func writeIntField(encoder *jsontext.Encoder, name string, value int64) error {
	if err := encoder.WriteToken(jsontext.String(name)); err != nil {
		return fmt.Errorf("descriptor: render graph: %w", err)
	}
	if err := encoder.WriteToken(jsontext.Int(value)); err != nil {
		return fmt.Errorf("descriptor: render graph: %w", err)
	}
	return nil
}

func (g Graph) validate() error {
	if g.SchemaVersion != SchemaVersion {
		return fmt.Errorf("descriptor: graph schema_version %d is not %d", g.SchemaVersion, SchemaVersion)
	}
	if strings.TrimSpace(g.Revision) == "" {
		return errors.New("descriptor: graph revision must not be empty")
	}
	nodes := make(map[string]struct{}, len(g.Nodes))
	for _, node := range g.Nodes {
		if node.SchemaVersion != SchemaVersion {
			return fmt.Errorf("descriptor: node %q schema_version %d is not %d", node.ID, node.SchemaVersion, SchemaVersion)
		}
		if err := validateNodeID(node.ID, node.Kind); err != nil {
			return err
		}
		if strings.TrimSpace(node.Name) == "" {
			return fmt.Errorf("descriptor: node %q has no name", node.ID)
		}
		if err := node.SourceSpan.validate(); err != nil {
			return fmt.Errorf("descriptor: node %q span: %w", node.ID, err)
		}
		if _, ok := nodes[node.ID]; ok {
			return fmt.Errorf("descriptor: duplicate node %q", node.ID)
		}
		nodes[node.ID] = struct{}{}
	}
	for _, edge := range g.Edges {
		if strings.TrimSpace(edge.From) == "" || strings.TrimSpace(edge.To) == "" {
			return errors.New("descriptor: edge must name both endpoints")
		}
		if _, ok := nodes[edge.From]; !ok {
			return fmt.Errorf("descriptor: edge %q -> %q names missing node %q", edge.From, edge.To, edge.From)
		}
		if _, ok := nodes[edge.To]; !ok {
			return fmt.Errorf("descriptor: edge %q -> %q names missing node %q", edge.From, edge.To, edge.To)
		}
		switch edge.Kind {
		case "handles", "accepts", "returns", "publishes", "consumes":
		default:
			return fmt.Errorf("descriptor: edge %q has unknown kind %q", edge.From+" -> "+edge.To, edge.Kind)
		}
		if edge.Confidence != "declared" {
			return fmt.Errorf("descriptor: edge %q confidence %q is not declared", edge.From+" -> "+edge.To, edge.Confidence)
		}
		if strings.TrimSpace(edge.Evidence) == "" {
			return fmt.Errorf("descriptor: edge %q has no evidence", edge.From+" -> "+edge.To)
		}
	}
	return nil
}

func validateNodeID(id, kind string) error {
	var prefix string
	switch kind {
	case "message":
		prefix = "message:"
	case "event":
		prefix = "event:"
	case "handler":
		prefix = "handler:"
	case "DTO":
		prefix = "dto:"
	case "symbol":
		prefix = "symbol:"
	default:
		return fmt.Errorf("descriptor: node %q has unknown kind %q", id, kind)
	}
	if !strings.HasPrefix(id, prefix) {
		return fmt.Errorf("descriptor: node %q has wrong prefix for kind %q", id, kind)
	}
	if strings.TrimSpace(strings.TrimPrefix(id, prefix)) == "" {
		return fmt.Errorf("descriptor: node %q has no subject", id)
	}
	return nil
}

func (s SourceSpan) validate() error {
	if s.File == "" {
		if s.StartLine == 0 && s.StartColumn == 0 && s.EndLine == 0 && s.EndColumn == 0 {
			return nil
		}
		return errors.New("positions need a file")
	}
	if s.StartLine == 0 {
		return errors.New("start_line must be at least 1")
	}
	if s.EndLine == 0 {
		if s.EndColumn != 0 {
			return errors.New("end_column needs an end_line")
		}
		return nil
	}
	if s.EndLine < s.StartLine {
		return errors.New("end_line must be at or after start_line")
	}
	if s.EndLine == s.StartLine && s.StartColumn != 0 && s.EndColumn != 0 && s.EndColumn < s.StartColumn {
		return errors.New("end_column must be at or after start_column")
	}
	return nil
}
