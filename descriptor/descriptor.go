// Package descriptor exports Staffetta's declared message topology as an
// intelligence graph document. It reads declared values only, calls no
// handler and runs no publisher. It does not observe runtime traffic or prove
// that a declared edge is used.
package descriptor

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/concertalis/staffetta"
)

// SchemaVersion is the graph schema version this package writes.
const SchemaVersion = 1

// SourceSpan names the region of source that declared a message. A zero span
// means the declaration site is unknown.
type SourceSpan struct {
	File        string
	StartLine   uint32
	StartColumn uint32
	EndLine     uint32
	EndColumn   uint32
}

// Node is one graph node in the exported document.
type Node struct {
	ID            string
	Kind          string
	Name          string
	SourceSpan    SourceSpan
	SchemaVersion int
}

// Edge is one declared relationship with its evidence.
type Edge struct {
	From       string
	Kind       string
	To         string
	Confidence string
	Evidence   string
}

// Graph is one deterministic descriptor export.
type Graph struct {
	Revision      string
	Nodes         []Node
	Edges         []Edge
	SchemaVersion int
}

// Export projects message descriptors onto the intelligence graph.
//
// The graph has message, event, handler, DTO and symbol nodes and only the
// declared handles, accepts, returns and publishes edges. Workers add a
// declared consumes edge from each handler of a message on a worker queue,
// with worker and queue in the evidence and no node for either. Anonymous
// handlers get handler:anonymous/<message>/<number> nodes, numbered per
// message in descriptor order. Shared nodes, repeated edges and repeated
// consume claims are emitted once. The result is deterministic and the same
// input produces the same bytes.
func Export(messages []staffetta.MessageDescriptor, workers ...staffetta.WorkerDescriptor) (Graph, error) {
	orderedWorkers, err := validateWorkers(workers)
	if err != nil {
		return Graph{}, err
	}
	workerForQueue := make(map[string]string)
	for _, worker := range orderedWorkers {
		for _, queue := range worker.Queues {
			if _, exists := workerForQueue[queue]; !exists {
				workerForQueue[queue] = worker.Name
			}
		}
	}
	ordered := slices.Clone(messages)
	slices.SortFunc(ordered, func(left, right staffetta.MessageDescriptor) int {
		if c := strings.Compare(left.Name, right.Name); c != 0 {
			return c
		}
		if c := strings.Compare(string(left.Kind), string(right.Kind)); c != 0 {
			return c
		}
		if c := left.Version - right.Version; c != 0 {
			return c
		}
		return strings.Compare(left.MessageType, right.MessageType)
	})

	nodes := make(map[string]Node)
	edges := make(map[string]Edge)
	seenMessages := make(map[string]struct{})
	addNode := func(node Node) error {
		if existing, ok := nodes[node.ID]; ok {
			if existing != node {
				return fmt.Errorf("descriptor: node %q is declared with conflicting fields", node.ID)
			}
			return nil
		}
		nodes[node.ID] = node
		return nil
	}
	addEdge := func(edge Edge) {
		key := edge.From + "\x00" + edge.Kind + "\x00" + edge.To
		if _, ok := edges[key]; !ok {
			edges[key] = edge
		}
	}

	for _, message := range ordered {
		if err := validateMessage(message); err != nil {
			return Graph{}, err
		}
		messageID, messageKind := messageNodeID(message)
		if _, ok := seenMessages[messageID]; ok {
			return Graph{}, fmt.Errorf("descriptor: duplicate message node %q", messageID)
		}
		seenMessages[messageID] = struct{}{}
		messageSpan, spanErr := messageSourceSpan(message.Source)
		if spanErr != nil {
			return Graph{}, fmt.Errorf("descriptor: message %q source: %w", message.Name, spanErr)
		}
		messageNode := Node{
			SchemaVersion: SchemaVersion,
			ID:            messageID,
			Kind:          messageKind,
			Name:          message.Name,
			SourceSpan:    messageSpan,
		}
		if err := addNode(messageNode); err != nil {
			return Graph{}, err
		}
		typeEvidence := messageEvidence(message.Source, message.Name, message.Version)
		messageType, typeErr := normalizeTypeName(message.MessageType)
		if typeErr != nil {
			return Graph{}, fmt.Errorf("descriptor: message %q type: %w", message.Name, typeErr)
		}
		if messageType != "" {
			dtoID := "dto:" + messageType
			if err := addNode(Node{
				SchemaVersion: SchemaVersion,
				ID:            dtoID,
				Kind:          "DTO",
				Name:          messageType,
			}); err != nil {
				return Graph{}, err
			}
			addEdge(Edge{From: messageID, Kind: "accepts", To: dtoID, Confidence: "declared", Evidence: typeEvidence})
		}
		resultType, resultErr := normalizeTypeName(message.ResultType)
		if resultErr != nil {
			return Graph{}, fmt.Errorf("descriptor: message %q result: %w", message.Name, resultErr)
		}
		if resultType != "" && message.Kind != staffetta.KindEvent {
			dtoID := "dto:" + resultType
			if err := addNode(Node{
				SchemaVersion: SchemaVersion,
				ID:            dtoID,
				Kind:          "DTO",
				Name:          resultType,
			}); err != nil {
				return Graph{}, err
			}
			addEdge(Edge{From: messageID, Kind: "returns", To: dtoID, Confidence: "declared", Evidence: typeEvidence})
		}

		anonymous := 0
		for _, handler := range message.Handlers {
			symbol := handler.Symbol
			if symbol == "" {
				anonymous++
				symbol = fmt.Sprintf("anonymous/%s/%d", message.Name, anonymous)
			} else if err := validateSymbol(symbol, "handler"); err != nil {
				return Graph{}, fmt.Errorf("descriptor: message %q handler: %w", message.Name, err)
			}
			handlerID := "handler:" + symbol
			if err := addNode(Node{
				SchemaVersion: SchemaVersion,
				ID:            handlerID,
				Kind:          "handler",
				Name:          symbol,
			}); err != nil {
				return Graph{}, err
			}
			if err := validateEvidenceSource(handler.Source); err != nil {
				return Graph{}, fmt.Errorf("descriptor: message %q handler %q source: %w", message.Name, symbol, err)
			}
			addEdge(Edge{
				From:       messageID,
				Kind:       "handles",
				To:         handlerID,
				Confidence: "declared",
				Evidence:   messageEvidence(handler.Source, message.Name, message.Version),
			})
			if workerName, ok := workerForQueue[message.Queue]; ok && message.Queue != "" {
				addEdge(Edge{
					From:       handlerID,
					Kind:       "consumes",
					To:         messageID,
					Confidence: "declared",
					Evidence:   fmt.Sprintf("worker %s reads queue %s for %s v%d", workerName, message.Queue, message.Name, message.Version),
				})
			}
		}
		for _, publisher := range message.Publishers {
			if err := validateSymbol(publisher.Symbol, "publisher"); err != nil {
				return Graph{}, fmt.Errorf("descriptor: message %q publisher: %w", message.Name, err)
			}
			publisherID := "symbol:" + publisher.Symbol
			if err := addNode(Node{
				SchemaVersion: SchemaVersion,
				ID:            publisherID,
				Kind:          "symbol",
				Name:          publisher.Symbol,
			}); err != nil {
				return Graph{}, err
			}
			if err := validateEvidenceSource(publisher.Source); err != nil {
				return Graph{}, fmt.Errorf("descriptor: message %q publisher %q source: %w", message.Name, publisher.Symbol, err)
			}
			fallback := publisher.Source
			if fallback.File == "" || fallback.Line <= 0 {
				fallback = message.Source
			}
			addEdge(Edge{
				From:       publisherID,
				Kind:       "publishes",
				To:         messageID,
				Confidence: "declared",
				Evidence:   messageEvidence(fallback, message.Name, message.Version),
			})
		}
	}

	graph := Graph{
		SchemaVersion: SchemaVersion,
		Nodes:         make([]Node, 0, len(nodes)),
		Edges:         make([]Edge, 0, len(edges)),
	}
	for _, node := range nodes {
		graph.Nodes = append(graph.Nodes, node)
	}
	for _, edge := range edges {
		graph.Edges = append(graph.Edges, edge)
	}
	slices.SortFunc(graph.Nodes, func(left, right Node) int {
		return strings.Compare(left.ID, right.ID)
	})
	slices.SortFunc(graph.Edges, func(left, right Edge) int {
		if c := strings.Compare(left.From, right.From); c != 0 {
			return c
		}
		if c := strings.Compare(left.Kind, right.Kind); c != 0 {
			return c
		}
		return strings.Compare(left.To, right.To)
	})
	graph.Revision = graphRevision(graph.Nodes, graph.Edges)
	return graph, nil
}

func validateMessage(message staffetta.MessageDescriptor) error {
	if !validWireName(message.Name) {
		return fmt.Errorf("descriptor: message name %q is invalid", message.Name)
	}
	if message.Version < 1 {
		return fmt.Errorf("descriptor: message %q version must be at least 1", message.Name)
	}
	switch message.Kind {
	case staffetta.KindCommand, staffetta.KindQuery, staffetta.KindEvent:
	default:
		return fmt.Errorf("descriptor: message %q has unknown kind %q", message.Name, message.Kind)
	}
	if message.Queue != "" && !validWireName(message.Queue) {
		return fmt.Errorf("descriptor: message %q queue is invalid", message.Name)
	}
	return nil
}

func validateWorkers(workers []staffetta.WorkerDescriptor) ([]staffetta.WorkerDescriptor, error) {
	ordered := make([]staffetta.WorkerDescriptor, 0, len(workers))
	names := make(map[string]struct{}, len(workers))
	for _, worker := range workers {
		if !validWireName(worker.Name) {
			return nil, fmt.Errorf("descriptor: worker name %q is invalid", worker.Name)
		}
		if _, duplicate := names[worker.Name]; duplicate {
			return nil, fmt.Errorf("descriptor: duplicate worker %q", worker.Name)
		}
		names[worker.Name] = struct{}{}
		if len(worker.Queues) == 0 {
			return nil, fmt.Errorf("descriptor: worker %q has no queues", worker.Name)
		}
		queues := slices.Clone(worker.Queues)
		seen := make(map[string]struct{}, len(queues))
		for _, queue := range queues {
			if !validWireName(queue) {
				return nil, fmt.Errorf("descriptor: worker %q queue %q is invalid", worker.Name, queue)
			}
			if _, duplicate := seen[queue]; duplicate {
				return nil, fmt.Errorf("descriptor: worker %q has duplicate queue %q", worker.Name, queue)
			}
			seen[queue] = struct{}{}
		}
		slices.Sort(queues)
		ordered = append(ordered, staffetta.WorkerDescriptor{Name: worker.Name, Queues: queues})
	}
	slices.SortFunc(ordered, func(left, right staffetta.WorkerDescriptor) int {
		return strings.Compare(left.Name, right.Name)
	})
	return ordered, nil
}

func messageNodeID(message staffetta.MessageDescriptor) (string, string) {
	if message.Kind == staffetta.KindEvent {
		return "event:" + message.Name, "event"
	}
	return "message:" + message.Name, "message"
}

func validateSymbol(symbol, role string) error {
	if symbol == "" || symbol != strings.TrimSpace(symbol) {
		return fmt.Errorf("%s symbol must be non-empty without surrounding whitespace", role)
	}
	return nil
}

func normalizeTypeName(name string) (string, error) {
	if name == "" {
		return "", nil
	}
	if name != strings.TrimSpace(name) {
		return "", errors.New("type name must not have surrounding whitespace")
	}
	normalized := strings.TrimLeft(name, "*[]")
	if normalized == "" {
		return "", errors.New("type name has no subject")
	}
	return normalized, nil
}

func validateEvidenceSource(source staffetta.Source) error {
	if source.File == "" && source.Line == 0 {
		return nil
	}
	if strings.TrimSpace(source.File) == "" {
		return errors.New("source line needs a file")
	}
	if source.Line <= 0 {
		return errors.New("source needs a positive line")
	}
	return nil
}

func messageSourceSpan(source staffetta.Source) (SourceSpan, error) {
	if err := validateEvidenceSource(source); err != nil {
		return SourceSpan{}, err
	}
	if source.File == "" {
		return SourceSpan{}, nil
	}
	if int64(source.Line) > math.MaxUint32 {
		return SourceSpan{}, errors.New("source line overflows the graph span")
	}
	// #nosec G115 -- source.Line is checked against math.MaxUint32 above.
	return SourceSpan{File: source.File, StartLine: uint32(source.Line)}, nil
}

func messageEvidence(source staffetta.Source, name string, version int) string {
	location := ""
	if source.File != "" && source.Line > 0 {
		location = fmt.Sprintf("%s:%d ", source.File, source.Line)
	}
	return fmt.Sprintf("%sregisters %s v%d", location, name, version)
}

func graphRevision(nodes []Node, edges []Edge) string {
	hash := sha256.New()
	_, _ = fmt.Fprintf(hash, "schema=%d\n", SchemaVersion)
	for _, node := range nodes {
		_, _ = fmt.Fprintf(hash, "node|%s|%s|%s|%d|%s|%d|%d|%d|%d\n",
			node.ID, node.Kind, node.Name, node.SchemaVersion, node.SourceSpan.File,
			node.SourceSpan.StartLine, node.SourceSpan.StartColumn, node.SourceSpan.EndLine, node.SourceSpan.EndColumn)
	}
	for _, edge := range edges {
		_, _ = fmt.Fprintf(hash, "edge|%s|%s|%s|%s|%s\n", edge.From, edge.Kind, edge.To, edge.Confidence, edge.Evidence)
	}
	return hex.EncodeToString(hash.Sum(nil))
}

func validWireName(name string) bool {
	if name == "" || strings.TrimSpace(name) != name {
		return false
	}
	for segment := range strings.SplitSeq(name, ".") {
		if segment == "" || segment[0] < 'a' || segment[0] > 'z' {
			return false
		}
		for index := 1; index < len(segment); index++ {
			letter := segment[index]
			if (letter < 'a' || letter > 'z') && (letter < '0' || letter > '9') && letter != '_' {
				return false
			}
		}
	}
	return true
}
