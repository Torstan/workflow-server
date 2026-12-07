package order

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"google.golang.org/protobuf/types/known/anypb"

	workerpb "workflow-server/gen/workflow/worker"
	"workflow-server/workflow/worker"
)

// PipelineHandlers returns worker handlers covering all 6 steps of BuildDynamicOrderDAG.
// Set failCoupon to true to demonstrate ALL_SETTLED graceful degradation in the aggregate step.
func PipelineHandlers(failCoupon bool) []worker.Handler {
	return []worker.Handler{
		{TaskType: "order.validate", TaskVersion: 1, Execute: handleValidate},
		{TaskType: "order.inventory", TaskVersion: 1, Execute: handleInventory},
		{TaskType: "order.pricing", TaskVersion: 2, Execute: handlePricingV2},
		{TaskType: "order.coupon", TaskVersion: 1, Execute: handleCoupon(failCoupon)},
		{TaskType: "order.aggregate", TaskVersion: 1, Execute: handleAggregate},
		{TaskType: "order.dispatch", TaskVersion: 1, Execute: handleDispatch},
	}
}

func handleValidate(ctx context.Context, task *workerpb.AssignedTask) (*anypb.Any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	raw := task.GetWorkflowInput().GetValue()
	if len(raw) == 0 {
		return nil, errors.New("empty order input")
	}
	var req OrderRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, fmt.Errorf("decode order input: %w", err)
	}
	if strings.TrimSpace(req.OrderID) == "" {
		return nil, errors.New("order_id is required")
	}
	out, err := json.Marshal(map[string]any{"valid": true, "order_id": req.OrderID})
	if err != nil {
		return nil, err
	}
	return &anypb.Any{TypeUrl: "type.googleapis.com/order.ValidateOutJSON", Value: out}, nil
}

func handleInventory(ctx context.Context, _ *workerpb.AssignedTask) (*anypb.Any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	out, err := json.Marshal(map[string]any{"reserved": true})
	if err != nil {
		return nil, err
	}
	return &anypb.Any{TypeUrl: "type.googleapis.com/order.InventoryOutJSON", Value: out}, nil
}

func handlePricingV2(ctx context.Context, _ *workerpb.AssignedTask) (*anypb.Any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	out, err := json.Marshal(map[string]any{"amount_cents": 19900, "engine": "v2"})
	if err != nil {
		return nil, err
	}
	return &anypb.Any{TypeUrl: "type.googleapis.com/order.PricingOutJSON", Value: out}, nil
}

func handleCoupon(fail bool) func(context.Context, *workerpb.AssignedTask) (*anypb.Any, error) {
	return func(ctx context.Context, _ *workerpb.AssignedTask) (*anypb.Any, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if fail {
			return nil, errors.New("coupon service timeout")
		}
		out, err := json.Marshal(map[string]any{"discount_cents": 2000})
		if err != nil {
			return nil, err
		}
		return &anypb.Any{TypeUrl: "type.googleapis.com/order.CouponOutJSON", Value: out}, nil
	}
}

func handleAggregate(ctx context.Context, task *workerpb.AssignedTask) (*anypb.Any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	deps := task.GetDependencies()

	for _, required := range []string{"inventory", "pricing"} {
		dep := deps[required]
		if dep == nil || dep.GetStatus() != workerpb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED {
			return nil, fmt.Errorf("%s branch failed: %s", required, dep.GetErrorMessage())
		}
	}

	couponApplied := false
	var couponRaw json.RawMessage
	if c := deps["coupon"]; c != nil && c.GetStatus() == workerpb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED {
		couponApplied = true
		couponRaw = json.RawMessage(c.GetOutput().GetValue())
	}

	payload := map[string]any{
		"inventory":      json.RawMessage(deps["inventory"].GetOutput().GetValue()),
		"pricing":        json.RawMessage(deps["pricing"].GetOutput().GetValue()),
		"coupon_applied": couponApplied,
	}
	if couponApplied {
		payload["coupon"] = couponRaw
	}
	out, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	return &anypb.Any{TypeUrl: "type.googleapis.com/order.AggregateOutJSON", Value: out}, nil
}

func handleDispatch(ctx context.Context, task *workerpb.AssignedTask) (*anypb.Any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	agg := task.GetDependencies()["aggregate"]
	if agg == nil || agg.GetStatus() != workerpb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED {
		return nil, errors.New("missing succeeded aggregate dependency")
	}
	out, err := json.Marshal(map[string]any{
		"dispatched": true,
		"aggregate":  json.RawMessage(agg.GetOutput().GetValue()),
	})
	if err != nil {
		return nil, err
	}
	return &anypb.Any{TypeUrl: "type.googleapis.com/order.DispatchOutJSON", Value: out}, nil
}
