package demo

import (
	"context"
	"fmt"
	"time"

	"google.golang.org/protobuf/types/known/wrapperspb"
	"workflowmvp/business/app"
	"workflowmvp/workflow"
)

type Builder struct{}

func (Builder) Build(_ context.Context, r app.Request) (workflow.CreateRequest, error) {
	// Demo expects google.protobuf.StringValue input.
	m, err := workflow.NewMessage(workflow.ProtoEnvelope{TypeURL: r.Payload.TypeURL, Data: r.Payload.Data})
	if err != nil {
		return workflow.CreateRequest{}, err
	}
	s, ok := m.(*wrapperspb.StringValue)
	if !ok {
		return workflow.CreateRequest{}, fmt.Errorf("demo wants google.protobuf.StringValue")
	}
	input, _ := workflow.MarshalMessage(s)
	fallback, _ := workflow.MarshalMessage(wrapperspb.String("fallback"))
	return workflow.CreateRequest{Type: "demo", Version: 1, Priority: 10, MaxConcurrency: 2, Timeout: time.Minute, Input: input, Fallback: fallback, ResultTaskKey: "grpc",
		Tasks: []workflow.TaskDefinition{
			{Key: "http", Type: "demo_http", Version: 1, MaxAttempts: 3,
				InputTypeURL: "type.googleapis.com/demo.EnrichInput", Bindings: []workflow.Binding{{Target: "text", Source: "workflow.input.value"}}},
			{Key: "grpc", Type: "demo_grpc", Version: 1, MaxAttempts: 3, DependsOn: []string{"http"},
				InputTypeURL: "type.googleapis.com/demo.FormatInput", Bindings: []workflow.Binding{{Target: "text", Source: "tasks.http.output.text"}}},
		}}, nil
}
