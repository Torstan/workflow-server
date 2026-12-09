package order

import (
	"errors"
	"fmt"
	"time"

	"workflow-server/examples/order/orderpb"
	"workflow-server/workflow"
)

// BuildDynamicOrderDAG constructs the 6-step order fulfillment DAG request.
func BuildDynamicOrderDAG(req *orderpb.OrderRequest) (workflow.CreateRequest, error) {
	if req == nil {
		return workflow.CreateRequest{}, errors.New("order request is required")
	}
	inputEnv, err := workflow.MarshalMessage(req)
	if err != nil {
		return workflow.CreateRequest{}, fmt.Errorf("marshal order request: %w", err)
	}
	fallbackEnv, err := workflow.MarshalMessage(&orderpb.OrderFallback{Status: "degraded", Reason: "workflow timeout"})
	if err != nil {
		return workflow.CreateRequest{}, fmt.Errorf("marshal order fallback: %w", err)
	}
	priority := 10
	if req.GetVip() {
		priority = 100
	}
	return workflow.CreateRequest{
		Type: "order.pipeline", Version: 1, Priority: priority, MaxConcurrency: 2,
		Timeout: 90 * time.Second, Input: inputEnv, Fallback: fallbackEnv, ResultTaskKey: "dispatch",
		Tasks: []workflow.TaskDefinition{
			{Key: "validate", Type: "order.validate", Version: 1, MaxAttempts: 2},
			{Key: "inventory", Type: "order.inventory", Version: 1, DependsOn: []string{"validate"}, Priority: 20, MaxAttempts: 3},
			{Key: "pricing", Type: "order.pricing", Version: 2, DependsOn: []string{"validate"}, Priority: 10, MaxAttempts: 3},
			{Key: "coupon", Type: "order.coupon", Version: 1, DependsOn: []string{"validate"}, MaxAttempts: 1},
			{Key: "aggregate", Type: "order.aggregate", Version: 1, DependsOn: []string{"inventory", "pricing", "coupon"}, JoinPolicy: workflow.JoinPolicyAllSettled, MaxAttempts: 2},
			{Key: "dispatch", Type: "order.dispatch", Version: 1, DependsOn: []string{"aggregate"}, JoinPolicy: workflow.JoinPolicyAllSucceeded, MaxAttempts: 3},
		},
	}, nil
}
