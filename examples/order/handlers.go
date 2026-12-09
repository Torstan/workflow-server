package order

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	"workflow-server/examples/order/orderpb"
	workerpb "workflow-server/gen/workflow/worker"
	"workflow-server/workflow/worker"
)

// PipelineHandlers returns worker handlers covering all 6 steps of BuildDynamicOrderDAG.
// Set failCoupon to true to demonstrate ALL_SETTLED graceful degradation in the aggregate step.
func PipelineHandlers(failCoupon bool) []worker.Handler {
	return []worker.Handler{
		{TaskType: "order.validate", TaskVersion: 1, Execute: handleValidate},
		{TaskType: "order.inventory", TaskVersion: 1, Execute: func(context.Context, *workerpb.AssignedTask) (*anypb.Any, error) {
			return anypb.New(&orderpb.InventoryResult{Reserved: true})
		}},
		{TaskType: "order.pricing", TaskVersion: 2, Execute: func(context.Context, *workerpb.AssignedTask) (*anypb.Any, error) {
			return anypb.New(&orderpb.PricingResult{AmountCents: 19900, Engine: "v2"})
		}},
		{TaskType: "order.coupon", TaskVersion: 1, Execute: func(context.Context, *workerpb.AssignedTask) (*anypb.Any, error) {
			if failCoupon {
				return nil, errors.New("coupon service timeout")
			}
			return anypb.New(&orderpb.CouponResult{DiscountCents: 2000})
		}},
		{TaskType: "order.aggregate", TaskVersion: 1, Execute: handleAggregate},
		{TaskType: "order.dispatch", TaskVersion: 1, Execute: handleDispatch},
	}
}

func unmarshalAny(a *anypb.Any, dst proto.Message) error {
	if a == nil || a.GetTypeUrl() == "" {
		return errors.New("empty protobuf payload")
	}
	return a.UnmarshalTo(dst)
}

func decodeRequiredDep(deps map[string]*workerpb.StepOutcome, key string, dst proto.Message) error {
	dep := deps[key]
	if dep == nil || dep.GetStatus() != workerpb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED {
		return fmt.Errorf("%s branch failed: %s", key, dep.GetErrorMessage())
	}
	if err := unmarshalAny(dep.GetOutput(), dst); err != nil {
		return fmt.Errorf("decode %s output: %w", key, err)
	}
	return nil
}

func handleValidate(_ context.Context, task *workerpb.AssignedTask) (*anypb.Any, error) {
	var req orderpb.OrderRequest
	if err := unmarshalAny(task.GetWorkflowInput(), &req); err != nil {
		return nil, fmt.Errorf("decode order input: %w", err)
	}
	if strings.TrimSpace(req.GetOrderId()) == "" {
		return nil, errors.New("order_id is required")
	}
	return anypb.New(&orderpb.ValidateResult{Valid: true, OrderId: req.GetOrderId()})
}

func handleAggregate(_ context.Context, task *workerpb.AssignedTask) (*anypb.Any, error) {
	deps := task.GetDependencies()
	var inv orderpb.InventoryResult
	if err := decodeRequiredDep(deps, "inventory", &inv); err != nil {
		return nil, err
	}
	var pricing orderpb.PricingResult
	if err := decodeRequiredDep(deps, "pricing", &pricing); err != nil {
		return nil, err
	}
	out := &orderpb.AggregateResult{Inventory: &inv, Pricing: &pricing}
	if c := deps["coupon"]; c != nil && c.GetStatus() == workerpb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED {
		var coupon orderpb.CouponResult
		if err := unmarshalAny(c.GetOutput(), &coupon); err != nil {
			return nil, fmt.Errorf("decode coupon output: %w", err)
		}
		out.CouponApplied = true
		out.Coupon = &coupon
	}
	return anypb.New(out)
}

func handleDispatch(_ context.Context, task *workerpb.AssignedTask) (*anypb.Any, error) {
	var agg orderpb.AggregateResult
	if err := decodeRequiredDep(task.GetDependencies(), "aggregate", &agg); err != nil {
		return nil, err
	}
	return anypb.New(&orderpb.DispatchResult{Dispatched: true, Aggregate: &agg})
}
