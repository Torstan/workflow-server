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
	m, err := workflow.NewMessage(r.Payload)
	if err != nil {
		return workflow.CreateRequest{}, err
	}
	if _, ok := m.(*wrapperspb.StringValue); !ok {
		return workflow.CreateRequest{}, fmt.Errorf("demo wants google.protobuf.StringValue")
	}
	fallback, err := workflow.MarshalMessage(wrapperspb.String("fallback"))
	if err != nil {
		return workflow.CreateRequest{}, err
	}
	return workflow.CreateRequest{Type: "demo", Version: 1, Priority: 10, MaxConcurrency: 2, Timeout: time.Minute, Input: r.Payload, Fallback: fallback, ResultTaskKey: "grpc",
		Tasks: []workflow.TaskDefinition{
			{Key: "http", Type: "demo_http", Version: 1, MaxAttempts: 3},
			{Key: "grpc", Type: "demo_grpc", Version: 1, MaxAttempts: 3, DependsOn: []string{"http"}},
		}}, nil
}
