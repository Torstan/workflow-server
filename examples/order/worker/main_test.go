package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"unicode/utf8"

	"google.golang.org/protobuf/types/known/anypb"

	"workflow-server/examples/order/orderpb"
	workerpb "workflow-server/gen/workflow/worker"
	"workflow-server/workflow/worker"
)

func TestWithSummaryLog(t *testing.T) {
	var lines []string
	logf := func(format string, args ...any) {
		lines = append(lines, fmt.Sprintf(format, args...))
	}
	task := &workerpb.AssignedTask{WorkflowId: "wf-1", StepName: "step-a"}

	handlers := withSummaryLog(logf, []worker.Handler{
		{
			TaskType: "order.ok", TaskVersion: 1,
			Execute: func(context.Context, *workerpb.AssignedTask) (*anypb.Any, error) {
				return &anypb.Any{TypeUrl: "type.googleapis.com/order.Out", Value: []byte(`{"ok":true}`)}, nil
			},
		},
		{
			TaskType: "order.proto.validate", TaskVersion: 1,
			Execute: func(context.Context, *workerpb.AssignedTask) (*anypb.Any, error) {
				return anypb.New(&orderpb.ValidateResult{Valid: true, OrderId: "ord-1001"})
			},
		},
		{
			TaskType: "order.proto.pricing", TaskVersion: 2,
			Execute: func(context.Context, *workerpb.AssignedTask) (*anypb.Any, error) {
				return anypb.New(&orderpb.PricingResult{AmountCents: 19900, Engine: "v2"})
			},
		},
		{
			TaskType: "order.bin", TaskVersion: 1,
			Execute: func(context.Context, *workerpb.AssignedTask) (*anypb.Any, error) {
				return &anypb.Any{TypeUrl: "type.googleapis.com/order.Bin", Value: []byte{0xff, 0xfe, 0x01}}, nil
			},
		},
		{
			TaskType: "order.ctrl", TaskVersion: 1,
			Execute: func(context.Context, *workerpb.AssignedTask) (*anypb.Any, error) {
				return &anypb.Any{TypeUrl: "type.googleapis.com/order.UnknownProto", Value: []byte{0x08, 0x01}}, nil
			},
		},
		{
			TaskType: "order.long", TaskVersion: 1,
			Execute: func(context.Context, *workerpb.AssignedTask) (*anypb.Any, error) {
				return &anypb.Any{TypeUrl: "type.googleapis.com/order.Long", Value: []byte(strings.Repeat("中", 200))}, nil
			},
		},
		{
			TaskType: "order.fail", TaskVersion: 2,
			Execute: func(context.Context, *workerpb.AssignedTask) (*anypb.Any, error) {
				return nil, errors.New("coupon service timeout")
			},
		},
		{
			TaskType: "order.cancel", TaskVersion: 1,
			Execute: func(ctx context.Context, _ *workerpb.AssignedTask) (*anypb.Any, error) {
				return nil, ctx.Err()
			},
		},
	})

	if out, err := handlers[0].Execute(context.Background(), task); err != nil || out.GetTypeUrl() != "type.googleapis.com/order.Out" {
		t.Fatalf("ok handler = (%v, %v)", out, err)
	}
	if _, err := handlers[1].Execute(context.Background(), task); err != nil {
		t.Fatalf("proto validate handler err = %v", err)
	}
	if _, err := handlers[2].Execute(context.Background(), task); err != nil {
		t.Fatalf("proto pricing handler err = %v", err)
	}
	if _, err := handlers[3].Execute(context.Background(), task); err != nil {
		t.Fatalf("bin handler err = %v", err)
	}
	if _, err := handlers[4].Execute(context.Background(), task); err != nil {
		t.Fatalf("ctrl handler err = %v", err)
	}
	if _, err := handlers[5].Execute(context.Background(), task); err != nil {
		t.Fatalf("long handler err = %v", err)
	}
	if _, err := handlers[6].Execute(context.Background(), task); err == nil || err.Error() != "coupon service timeout" {
		t.Fatalf("fail handler err = %v", err)
	}
	cctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := handlers[7].Execute(cctx, task); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel handler err = %v, want context.Canceled", err)
	}

	if len(lines) != 8 {
		t.Fatalf("logged %d lines, want 8: %v", len(lines), lines)
	}
	for i, want := range [][]string{
		{"[STEP_SUMMARY] workflow=wf-1", "step=step-a", "type=order.ok/v1", "status=SUCCEEDED", `payload={"ok":true}`},
		{"[STEP_SUMMARY] workflow=wf-1", "step=step-a", "type=order.proto.validate/v1", "status=SUCCEEDED", "type_url=type.googleapis.com/order.v1.ValidateResult", `"order_id":"ord-1001"`},
		{"[STEP_SUMMARY] workflow=wf-1", "step=step-a", "type=order.proto.pricing/v2", "status=SUCCEEDED", "type_url=type.googleapis.com/order.v1.PricingResult", `"amount_cents":"19900"`, `"engine":"v2"`},
		{"[STEP_SUMMARY] workflow=wf-1", "type=order.bin/v1", "status=SUCCEEDED", "payload=<3 bytes>"},
		{"[STEP_SUMMARY] workflow=wf-1", "type=order.ctrl/v1", "status=SUCCEEDED", "payload=<2 bytes>"},
		{"[STEP_SUMMARY] workflow=wf-1", "type=order.long/v1", "status=SUCCEEDED", "...(truncated,600 bytes)"},
		{"[STEP_SUMMARY] workflow=wf-1", "type=order.fail/v2", "status=FAILED", `reason="coupon service timeout"`},
		{"[STEP_SUMMARY] workflow=wf-1", "type=order.cancel/v1", "status=CANCELLED", `reason="context canceled"`},
	} {
		if !strings.HasPrefix(lines[i], "[STEP_SUMMARY] ") {
			t.Fatalf("line[%d] = %q, want prefix [STEP_SUMMARY] ", i, lines[i])
		}
		if !utf8.ValidString(lines[i]) {
			t.Fatalf("line[%d] is not valid UTF-8: %q", i, lines[i])
		}
		if strings.ContainsAny(lines[i], "\x01\x08\x12") {
			t.Fatalf("line[%d] leaked raw control bytes: %q", i, lines[i])
		}
		for _, sub := range want {
			if !strings.Contains(lines[i], sub) {
				t.Fatalf("line[%d] = %q, want substring %q", i, lines[i], sub)
			}
		}
	}
}
