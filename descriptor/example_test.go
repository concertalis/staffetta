package descriptor_test

import (
	"context"
	"fmt"

	"github.com/concertalis/staffetta"
	"github.com/concertalis/staffetta/descriptor"
)

type exampleUser struct {
	Name string
}

type exampleUserID struct {
	ID string
}

func ExampleExport() {
	contract := staffetta.Command[exampleUser, exampleUserID]("users.create", 1)
	builder := staffetta.NewBuilder()
	builder.Register(contract, func(context.Context, exampleUser) (exampleUserID, error) {
		return exampleUserID{}, nil
	}).
		Origin("internal/users/bus.go", 12).
		HandlerSymbol("example.com/app/users.Create")
	bus, err := builder.Build()
	if err != nil {
		panic(err)
	}
	graph, err := descriptor.Export(bus.Descriptors())
	if err != nil {
		panic(err)
	}
	for _, node := range graph.Nodes {
		fmt.Println(node.ID)
	}
	for _, edge := range graph.Edges {
		fmt.Printf("%s -%s-> %s\n", edge.From, edge.Kind, edge.To)
	}
	// Output:
	// dto:descriptor_test.exampleUser
	// dto:descriptor_test.exampleUserID
	// handler:example.com/app/users.Create
	// message:users.create
	// message:users.create -accepts-> dto:descriptor_test.exampleUser
	// message:users.create -handles-> handler:example.com/app/users.Create
	// message:users.create -returns-> dto:descriptor_test.exampleUserID
}
