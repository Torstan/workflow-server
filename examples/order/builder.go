// Package order contains runnable business integration examples referenced by INTEGRATION.md.
package order

import (
	"context"
	"fmt"
	"time"

	"google.golang.org/protobuf/types/known/wrapperspb"

	"workflowmvp/business/app"
	"workflowmvp/workflow"
)

// FulfillBuilder implements business/app.Builder for the "order.fulfill" HTTP workflow.
type FulfillBuilder struct{}

func (FulfillBuilder) Build(_ context.Context, r app.Request) (workflow.CreateRequest, error) {
	msg, err := workflow.NewMessage(r.Payload)
	if err != nil {
		return workflow.CreateRequest{}, err
	}
	if _, ok := msg.(*wrapperspb.StringValue); !ok {
		return workflow.CreateRequest{}, fmt.Errorf("order.fulfill requires google.protobuf.StringValue")
	}

	fallback, err := workflow.MarshalMessage(wrapperspb.String("order_timeout_fallback"))
	if err != nil {
		return workflow.CreateRequest{}, err
	}

	return workflow.CreateRequest{
		Type:           "order.fulfill",
		Version:        1,
		Priority:       10,
		MaxConcurrency: 2,
		Timeout:        2 * time.Minute,
		Input:          r.Payload,
		Fallback:       fallback,
		ResultTaskKey:  "dispatch",
		Tasks: []workflow.TaskDefinition{
			{Key: "validate", Type: "order_validate", Version: 1, MaxAttempts: 3},
			{Key: "dispatch", Type: "order_dispatch", Version: 1, MaxAttempts: 3, DependsOn: []string{"validate"}},
		},
	}, nil
}
