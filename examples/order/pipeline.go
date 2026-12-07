package order

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"workflow-server/workflow"
)

// OrderRequest is the JSON input carried through the dynamic order pipeline DAG.
type OrderRequest struct {
	OrderID string `json:"order_id"`
	UserID  string `json:"user_id"`
	VIP     bool   `json:"vip"`
}

// BuildDynamicOrderDAG constructs the 6-step order fulfillment DAG request.
func BuildDynamicOrderDAG(req OrderRequest) (workflow.CreateRequest, error) {
	rawInput, err := json.Marshal(req)
	if err != nil {
		return workflow.CreateRequest{}, err
	}
	fallbackBytes := []byte(`{"status":"degraded","reason":"workflow timeout"}`)

	priority := 10
	if req.VIP {
		priority = 100
	}

	return workflow.CreateRequest{
		Type:           "order.pipeline",
		Version:        1,
		Priority:       priority,
		MaxConcurrency: 2,
		Timeout:        90 * time.Second,
		Input: workflow.ProtoEnvelope{
			TypeURL: "type.googleapis.com/order.OrderRequestJSON",
			Data:    rawInput,
		},
		Fallback: workflow.ProtoEnvelope{
			TypeURL: "type.googleapis.com/order.FallbackJSON",
			Data:    fallbackBytes,
		},
		ResultTaskKey: "dispatch",
		Tasks: []workflow.TaskDefinition{
			{
				Key:         "validate",
				Type:        "order.validate",
				Version:     1,
				MaxAttempts: 2,
			},
			{
				Key:         "inventory",
				Type:        "order.inventory",
				Version:     1,
				DependsOn:   []string{"validate"},
				Priority:    20,
				MaxAttempts: 3,
			},
			{
				Key:         "pricing",
				Type:        "order.pricing",
				Version:     2,
				DependsOn:   []string{"validate"},
				Priority:    10,
				MaxAttempts: 3,
			},
			{
				Key:         "coupon",
				Type:        "order.coupon",
				Version:     1,
				DependsOn:   []string{"validate"},
				MaxAttempts: 1,
			},
			{
				Key:         "aggregate",
				Type:        "order.aggregate",
				Version:     1,
				DependsOn:   []string{"inventory", "pricing", "coupon"},
				JoinPolicy:  workflow.JoinPolicyAllSettled,
				MaxAttempts: 2,
			},
			{
				Key:         "dispatch",
				Type:        "order.dispatch",
				Version:     1,
				DependsOn:   []string{"aggregate"},
				JoinPolicy:  workflow.JoinPolicyAllSucceeded,
				MaxAttempts: 3,
			},
		},
	}, nil
}

// SubmitDynamicOrderDAG builds and persists the 6-step order fulfillment DAG via the in-process Go API.
func SubmitDynamicOrderDAG(ctx context.Context, wf workflow.Service, req OrderRequest) (string, error) {
	def, err := BuildDynamicOrderDAG(req)
	if err != nil {
		return "", err
	}
	return wf.Create(ctx, def)
}

// InspectAndCancelIfNeeded prints workflow detail and steps to out (defaults to os.Stdout)
// and optionally cancels a running workflow.
func InspectAndCancelIfNeeded(ctx context.Context, wf workflow.Service, workflowID string, cancelNow bool, out io.Writer) error {
	if out == nil {
		out = os.Stdout
	}
	detail, err := wf.Detail(ctx, workflowID)
	if errors.Is(err, workflow.ErrWorkflowNotFound) {
		return fmt.Errorf("workflow %s does not exist or has been pruned", workflowID)
	}
	if err != nil {
		return err
	}

	fmt.Fprintf(out, "Workflow %s [%s] status=%s deadline=%s\n",
		detail.Info.ID, detail.Info.Type, detail.Info.Status, formatLocalMicro(detail.Info.DeadlineAt))
	for _, step := range detail.Steps {
		changedAt := formatLocalMicro(time.UnixMicro(step.StateChangedAtUnixMicro))
		resultSummary := formatStepResult(step.Output.TypeURL, step.Output.Data)
		fmt.Fprintf(out, "  - step=%-12s status=%-10s policy=%-13s deps=%v changed_at=%s msg=%q%s\n",
			step.Name, step.Status, step.JoinPolicy, step.DependsOn, changedAt, step.Message, resultSummary)
	}

	if cancelNow && detail.Info.Status == workflow.Running {
		cancelled, err := wf.Cancel(ctx, workflowID)
		if err != nil {
			return err
		}
		fmt.Fprintf(out, "Cancel requested: transitioned=%v\n", cancelled)
	}
	return nil
}
