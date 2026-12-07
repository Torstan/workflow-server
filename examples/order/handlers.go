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
		{TaskType: "order.inventory", TaskVersion: 1, Execute: handleInventory},
		{TaskType: "order.pricing", TaskVersion: 2, Execute: handlePricingV2},
		{TaskType: "order.coupon", TaskVersion: 1, Execute: handleCoupon(failCoupon)},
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

func handleValidate(ctx context.Context, task *workerpb.AssignedTask) (*anypb.Any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	in := task.GetWorkflowInput()
	if in == nil || in.GetTypeUrl() == "" {
		return nil, errors.New("empty order input")
	}
	var req orderpb.OrderRequest
	if err := in.UnmarshalTo(&req); err != nil {
		return nil, fmt.Errorf("decode order input: %w", err)
	}
	if strings.TrimSpace(req.GetOrderId()) == "" {
		return nil, errors.New("order_id is required")
	}
	return anypb.New(&orderpb.ValidateResult{
		Valid:   true,
		OrderId: req.GetOrderId(),
	})
}

func handleInventory(ctx context.Context, _ *workerpb.AssignedTask) (*anypb.Any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return anypb.New(&orderpb.InventoryResult{Reserved: true})
}

func handlePricingV2(ctx context.Context, _ *workerpb.AssignedTask) (*anypb.Any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return anypb.New(&orderpb.PricingResult{
		AmountCents: 19900,
		Engine:      "v2",
	})
}

func handleCoupon(fail bool) func(context.Context, *workerpb.AssignedTask) (*anypb.Any, error) {
	return func(ctx context.Context, _ *workerpb.AssignedTask) (*anypb.Any, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if fail {
			return nil, errors.New("coupon service timeout")
		}
		return anypb.New(&orderpb.CouponResult{DiscountCents: 2000})
	}
}

func handleAggregate(ctx context.Context, task *workerpb.AssignedTask) (*anypb.Any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	deps := task.GetDependencies()

	var inv orderpb.InventoryResult
	if err := decodeRequiredDep(deps, "inventory", &inv); err != nil {
		return nil, err
	}
	var pricing orderpb.PricingResult
	if err := decodeRequiredDep(deps, "pricing", &pricing); err != nil {
		return nil, err
	}

	out := &orderpb.AggregateResult{
		Inventory: &inv,
		Pricing:   &pricing,
	}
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

func handleDispatch(ctx context.Context, task *workerpb.AssignedTask) (*anypb.Any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var agg orderpb.AggregateResult
	if err := decodeRequiredDep(task.GetDependencies(), "aggregate", &agg); err != nil {
		return nil, err
	}
	return anypb.New(&orderpb.DispatchResult{
		Dispatched: true,
		Aggregate:  &agg,
	})
}
