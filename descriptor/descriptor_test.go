package descriptor_test

import (
	"bytes"
	"context"
	"flag"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/concertalis/staffetta"
	"github.com/concertalis/staffetta/descriptor"
)

var update = flag.Bool("update", false, "update golden files")

type user struct {
	Name string
}

type userID struct {
	ID string
}

func createUser(context.Context, user) (userID, error) { return userID{}, nil }

func onUserChangedA(context.Context, user) error { return nil }

func onUserChangedB(context.Context, user) error { return nil }

func publishUser(context.Context, user) error { return nil }

func sampleMessages(t *testing.T) []staffetta.MessageDescriptor {
	t.Helper()
	builder := staffetta.NewBuilder()
	create := staffetta.Command[user, userID]("users.create", 1).OnQueue("commands")
	builder.Register(create, createUser).
		Origin("internal/users/bus.go", 12).
		HandlerSymbol("example.com/app/users.Create")
	get := staffetta.Query[user, userID]("users.get", 1)
	builder.Register(get, func(context.Context, user) (userID, error) {
		return userID{}, nil
	}).Origin("internal/users/bus.go", 16)
	changed := staffetta.Event[user]("users.changed", 2).OnQueue("events")
	builder.Subscribe(changed, onUserChangedA).
		Origin("internal/users/bus.go", 20).
		HandlerSymbol("example.com/app/users.OnUserChangedA")
	builder.Subscribe(changed, onUserChangedB).
		Origin("internal/users/bus.go", 24).
		HandlerSymbol("example.com/app/users.OnUserChangedB")
	builder.DeclarePublisher(changed, publishUser).
		Origin("internal/users/bus.go", 28).
		HandlerSymbol("example.com/app/users.Publish")
	builder.Declare(staffetta.Command[user, userID]("orders.cancel", 1)).
		Origin("internal/orders/bus.go", 7)
	bus, err := builder.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	return bus.Descriptors()
}

func sampleWorkers() []staffetta.WorkerDescriptor {
	return []staffetta.WorkerDescriptor{{Name: "mail", Queues: []string{"commands", "events"}}}
}

func TestExportGolden(t *testing.T) {
	t.Parallel()

	graph, err := descriptor.Export(sampleMessages(t), sampleWorkers()...)
	if err != nil {
		t.Fatalf("Export: %v", err)
	}
	got, err := graph.JSON()
	if err != nil {
		t.Fatalf("JSON: %v", err)
	}
	if *update {
		if mkdirErr := os.MkdirAll("testdata", 0o755); mkdirErr != nil {
			t.Fatalf("create testdata: %v", mkdirErr)
		}
		if writeErr := os.WriteFile(filepath.Join("testdata", "messages.golden.json"), got, 0o644); writeErr != nil {
			t.Fatalf("write golden: %v", writeErr)
		}
	}
	want, err := os.ReadFile(filepath.Join("testdata", "messages.golden.json"))
	if err != nil {
		t.Fatalf("read golden: %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("graph does not match golden\n--- got ---\n%s\n--- want ---\n%s", got, want)
	}
}

func TestExportJSONIsByteStable(t *testing.T) {
	t.Parallel()

	firstGraph, err := descriptor.Export(sampleMessages(t))
	if err != nil {
		t.Fatalf("Export: %v", err)
	}
	secondGraph, err := descriptor.Export(sampleMessages(t))
	if err != nil {
		t.Fatalf("Export again: %v", err)
	}
	first, err := firstGraph.JSON()
	if err != nil {
		t.Fatalf("JSON: %v", err)
	}
	second, err := secondGraph.JSON()
	if err != nil {
		t.Fatalf("JSON again: %v", err)
	}
	if !bytes.Equal(first, second) {
		t.Fatal("graph JSON is not byte-stable")
	}
}

func TestExportValidatesMessages(t *testing.T) {
	t.Parallel()

	valid := staffetta.MessageDescriptor{
		Name:        "users.create",
		Version:     1,
		Kind:        staffetta.KindCommand,
		MessageType: "example.User",
		ResultType:  "example.Result",
		Source:      staffetta.Source{File: "internal/users/bus.go", Line: 12},
		Handlers:    []staffetta.HandlerDescriptor{{Symbol: "example.com/app.Create", Source: staffetta.Source{File: "internal/users/bus.go", Line: 12}}},
		Publishers:  []staffetta.PublisherDescriptor{{Symbol: "example.com/app.Publish", Source: staffetta.Source{File: "internal/users/bus.go", Line: 14}}},
	}
	cases := []struct {
		edit func(*staffetta.MessageDescriptor)
		name string
	}{
		{func(m *staffetta.MessageDescriptor) { m.Name = "Users.Create" }, "invalid name"},
		{func(m *staffetta.MessageDescriptor) { m.Version = 0 }, "zero version"},
		{func(m *staffetta.MessageDescriptor) { m.Kind = "job" }, "unknown kind"},
		{func(m *staffetta.MessageDescriptor) { m.Source = staffetta.Source{File: "internal/users/bus.go"} }, "bad source"},
		{func(m *staffetta.MessageDescriptor) { m.Handlers[0].Symbol = " example.com/app.Create" }, "bad handler symbol"},
		{func(m *staffetta.MessageDescriptor) { m.Publishers[0].Symbol = "" }, "empty publisher symbol"},
		{func(m *staffetta.MessageDescriptor) { m.Publishers[0].Source = staffetta.Source{Line: 5} }, "bad publisher source"},
		{func(m *staffetta.MessageDescriptor) { m.Queue = "Bad" }, "bad queue"},
	}
	for _, tc := range cases {
		message := valid
		message.Handlers = append([]staffetta.HandlerDescriptor(nil), valid.Handlers...)
		message.Publishers = append([]staffetta.PublisherDescriptor(nil), valid.Publishers...)
		tc.edit(&message)
		if _, err := descriptor.Export([]staffetta.MessageDescriptor{message}); err == nil {
			t.Errorf("%s: got nil error", tc.name)
		}
	}
	if _, err := descriptor.Export([]staffetta.MessageDescriptor{valid}); err != nil {
		t.Fatalf("valid descriptor: %v", err)
	}
}

func TestExportAnonymousHandlersAreNumberedPerMessage(t *testing.T) {
	t.Parallel()

	messages := []staffetta.MessageDescriptor{
		{
			Name:    "users.get",
			Version: 1,
			Kind:    staffetta.KindQuery,
			Handlers: []staffetta.HandlerDescriptor{
				{Source: staffetta.Source{File: "internal/users/bus.go", Line: 10}},
				{Source: staffetta.Source{File: "internal/users/bus.go", Line: 11}},
			},
		},
		{
			Name:    "users.list",
			Version: 1,
			Kind:    staffetta.KindQuery,
			Handlers: []staffetta.HandlerDescriptor{
				{Source: staffetta.Source{File: "internal/users/bus.go", Line: 20}},
			},
		},
	}
	graph, err := descriptor.Export(messages)
	if err != nil {
		t.Fatalf("Export: %v", err)
	}
	want := map[string]bool{
		"handler:anonymous/users.get/1":  false,
		"handler:anonymous/users.get/2":  false,
		"handler:anonymous/users.list/1": false,
	}
	for _, node := range graph.Nodes {
		if _, ok := want[node.ID]; ok {
			want[node.ID] = true
		}
		if strings.Contains(node.ID, "anonymous/users.list/2") {
			t.Errorf("unexpected anonymous node %q", node.ID)
		}
	}
	for id, found := range want {
		if !found {
			t.Errorf("missing node %q", id)
		}
	}
}

func TestExportConsumesEdgesFromWorkers(t *testing.T) {
	t.Parallel()

	messages := sampleMessages(t)
	graph, err := descriptor.Export(messages, staffetta.WorkerDescriptor{Name: "mail", Queues: []string{"commands"}})
	if err != nil {
		t.Fatalf("Export: %v", err)
	}
	consumes := map[string]descriptor.Edge{}
	for _, edge := range graph.Edges {
		if edge.Kind == "consumes" {
			consumes[edge.From+"|"+edge.To] = edge
		}
	}
	want := map[string]string{
		"handler:example.com/app/users.Create|message:users.create": "worker mail reads queue commands for users.create v1",
	}
	if len(consumes) != len(want) {
		t.Errorf("consumes edges = %+v, want %d", consumes, len(want))
	}
	for key, evidence := range want {
		edge, ok := consumes[key]
		if !ok {
			t.Errorf("missing consumes edge %s", key)
			continue
		}
		if edge.Evidence != evidence || edge.Confidence != "declared" {
			t.Errorf("consumes edge %s = %+v, want declared with %q", key, edge, evidence)
		}
	}
	for _, edge := range graph.Edges {
		if edge.Kind == "handles" && edge.From == "message:users.create" && edge.To == "handler:example.com/app/users.Create" {
			continue
		}
		if edge.Kind == "handles" && edge.From == "event:users.changed" && strings.HasPrefix(edge.To, "handler:example.com/app/users.OnUserChanged") {
			continue
		}
		if edge.Kind == "consumes" || edge.Kind == "handles" || edge.Kind == "accepts" || edge.Kind == "returns" || edge.Kind == "publishes" {
			continue
		}
		t.Errorf("unexpected edge %+v", edge)
	}
	for _, node := range graph.Nodes {
		if strings.Contains(node.ID, "worker") || strings.Contains(node.ID, "queue") || strings.HasPrefix(node.ID, "symbol:mail") {
			t.Errorf("unexpected worker or queue node: %+v", node)
		}
	}
}

func TestExportConsumesEdgesCoverEventsAndAnonymousHandlers(t *testing.T) {
	t.Parallel()

	messages := sampleMessages(t)
	graph, err := descriptor.Export(messages,
		staffetta.WorkerDescriptor{Name: "mail", Queues: []string{"commands", "events"}},
		staffetta.WorkerDescriptor{Name: "audit", Queues: []string{"events"}},
	)
	if err != nil {
		t.Fatalf("Export: %v", err)
	}
	got := map[string]string{}
	consumesCount := 0
	for _, edge := range graph.Edges {
		if edge.Kind != "consumes" {
			continue
		}
		consumesCount++
		got[edge.From+"|"+edge.To] = edge.Evidence
	}
	want := map[string]string{
		"handler:example.com/app/users.Create|message:users.create":        "worker mail reads queue commands for users.create v1",
		"handler:example.com/app/users.OnUserChangedA|event:users.changed": "worker audit reads queue events for users.changed v2",
		"handler:example.com/app/users.OnUserChangedB|event:users.changed": "worker audit reads queue events for users.changed v2",
	}
	if len(got) != len(want) || consumesCount != len(want) {
		t.Errorf("consumes edges = %+v (count %d), want %+v", got, consumesCount, want)
	}
	for key, evidence := range want {
		if got[key] != evidence {
			t.Errorf("consumes edge %s evidence = %q, want %q", key, got[key], evidence)
		}
	}
	anonymous := []staffetta.MessageDescriptor{{
		Name:     "users.anonymous",
		Queue:    "commands",
		Version:  1,
		Kind:     staffetta.KindCommand,
		Handlers: []staffetta.HandlerDescriptor{{Source: staffetta.Source{File: "internal/users/bus.go", Line: 3}}},
	}}
	anonymousGraph, err := descriptor.Export(anonymous, staffetta.WorkerDescriptor{Name: "mail", Queues: []string{"commands"}})
	if err != nil {
		t.Fatalf("Export anonymous: %v", err)
	}
	found := false
	for _, edge := range anonymousGraph.Edges {
		if edge.Kind == "consumes" && edge.From == "handler:anonymous/users.anonymous/1" && edge.To == "message:users.anonymous" {
			found = true
			if edge.Evidence != "worker mail reads queue commands for users.anonymous v1" {
				t.Errorf("anonymous consumes evidence = %q", edge.Evidence)
			}
		}
	}
	if !found {
		t.Error("missing consumes edge from an anonymous handler")
	}
}

func TestExportWithoutWorkerHasNoConsumesEdges(t *testing.T) {
	t.Parallel()

	graph, err := descriptor.Export(sampleMessages(t))
	if err != nil {
		t.Fatalf("Export: %v", err)
	}
	for _, edge := range graph.Edges {
		if edge.Kind == "consumes" {
			t.Errorf("unexpected consumes edge without a worker: %+v", edge)
		}
	}
	for _, edge := range graph.Edges {
		if edge.Kind == "handles" && edge.From == "message:users.create" && edge.To == "handler:example.com/app/users.Create" {
			return
		}
	}
	t.Error("handles edge was lost without a worker")
}

func TestExportValidatesWorkers(t *testing.T) {
	t.Parallel()

	messages := sampleMessages(t)
	cases := map[string][]staffetta.WorkerDescriptor{
		"invalid worker name": {{Name: "Mail", Queues: []string{"commands"}}},
		"empty worker name":   {{Name: "", Queues: []string{"commands"}}},
		"empty queue list":    {{Name: "mail"}},
		"invalid queue":       {{Name: "mail", Queues: []string{"Bad"}}},
		"duplicate queue":     {{Name: "mail", Queues: []string{"commands", "commands"}}},
		"duplicate worker":    {{Name: "mail", Queues: []string{"commands"}}, {Name: "mail", Queues: []string{"events"}}},
	}
	for name, workers := range cases {
		if _, err := descriptor.Export(messages, workers...); err == nil {
			t.Errorf("%s: got nil error", name)
		}
	}
	if _, err := descriptor.Export(messages, staffetta.WorkerDescriptor{Name: "mail", Queues: []string{"unrelated"}}); err != nil {
		t.Errorf("worker on a queue with no messages: %v", err)
	}
}

func TestExportSharesNodesAndDeduplicatesEdges(t *testing.T) {
	t.Parallel()

	messages := []staffetta.MessageDescriptor{
		{
			Name:        "users.create",
			Version:     1,
			Kind:        staffetta.KindCommand,
			MessageType: "example.User",
			ResultType:  "example.User",
			Handlers: []staffetta.HandlerDescriptor{
				{Symbol: "example.com/app.Create"},
				{Symbol: "example.com/app.Create"},
			},
			Publishers: []staffetta.PublisherDescriptor{{Symbol: "example.com/app.Publish"}, {Symbol: "example.com/app.Publish"}},
		},
		{
			Name:        "users.get",
			Version:     1,
			Kind:        staffetta.KindQuery,
			MessageType: "*example.User",
			ResultType:  "[]example.User",
		},
	}
	graph, err := descriptor.Export(messages)
	if err != nil {
		t.Fatalf("Export: %v", err)
	}
	dtoCount := 0
	edgeKeys := map[string]int{}
	for _, node := range graph.Nodes {
		if node.ID == "dto:example.User" {
			dtoCount++
		}
	}
	if dtoCount != 1 {
		t.Errorf("shared DTO node count = %d, want 1", dtoCount)
	}
	for _, edge := range graph.Edges {
		edgeKeys[edge.From+"|"+edge.Kind+"|"+edge.To]++
		if edge.Confidence != "declared" {
			t.Errorf("edge confidence = %q, want declared", edge.Confidence)
		}
		if strings.TrimSpace(edge.Evidence) == "" {
			t.Errorf("edge %s %s %s has no evidence", edge.From, edge.Kind, edge.To)
		}
	}
	for key, count := range edgeKeys {
		if count != 1 {
			t.Errorf("edge %s appears %d times", key, count)
		}
	}
	wantEdges := []string{
		"message:users.create|accepts|dto:example.User",
		"message:users.create|returns|dto:example.User",
		"message:users.create|handles|handler:example.com/app.Create",
		"symbol:example.com/app.Publish|publishes|message:users.create",
		"message:users.get|accepts|dto:example.User",
		"message:users.get|returns|dto:example.User",
	}
	for _, key := range wantEdges {
		if edgeKeys[key] != 1 {
			t.Errorf("missing or repeated edge %s (count %d)", key, edgeKeys[key])
		}
	}
}

func TestExportSourceSpansAndEvidenceVersions(t *testing.T) {
	t.Parallel()

	graph, err := descriptor.Export(sampleMessages(t))
	if err != nil {
		t.Fatalf("Export: %v", err)
	}
	for _, node := range graph.Nodes {
		switch {
		case strings.HasPrefix(node.ID, "message:") || strings.HasPrefix(node.ID, "event:"):
			if node.SourceSpan.File == "" || node.SourceSpan.StartLine == 0 {
				t.Errorf("%s has no source span: %+v", node.ID, node.SourceSpan)
			}
		default:
			if node.SourceSpan != (descriptor.SourceSpan{}) {
				t.Errorf("%s should have an empty source span: %+v", node.ID, node.SourceSpan)
			}
		}
	}
	for _, edge := range graph.Edges {
		if !strings.Contains(edge.Evidence, "registers ") {
			t.Errorf("evidence %q does not say registers", edge.Evidence)
		}
	}
	wantEvidence := map[string]string{
		"message:users.create|returns|dto:descriptor_test.userID":            "internal/users/bus.go:12 registers users.create v1",
		"event:users.changed|accepts|dto:descriptor_test.user":               "internal/users/bus.go:20 registers users.changed v2",
		"symbol:example.com/app/users.Publish|publishes|event:users.changed": "internal/users/bus.go:28 registers users.changed v2",
	}
	foundEvidence := make(map[string]bool, len(wantEvidence))
	for _, edge := range graph.Edges {
		key := edge.From + "|" + edge.Kind + "|" + edge.To
		if want, ok := wantEvidence[key]; ok {
			foundEvidence[key] = true
			if edge.Evidence != want {
				t.Errorf("edge %s evidence = %q, want %q", key, edge.Evidence, want)
			}
		}
	}
	for key := range wantEvidence {
		if !foundEvidence[key] {
			t.Errorf("missing edge %s", key)
		}
	}
}

func TestGraphJSONValidatesTheGraph(t *testing.T) {
	t.Parallel()

	if _, err := (descriptor.Graph{}).JSON(); err == nil {
		t.Error("zero graph JSON: got nil error")
	}
	graph, err := descriptor.Export([]staffetta.MessageDescriptor{{
		Name:    "users.get",
		Version: 1,
		Kind:    staffetta.KindQuery,
	}})
	if err != nil {
		t.Fatalf("Export: %v", err)
	}
	graph.Nodes[0].Kind = "gadget"
	if _, err := graph.JSON(); err == nil {
		t.Error("JSON with unknown kind: got nil error")
	}
}
