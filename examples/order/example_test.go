package order_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"workflowmvp/business/app"
	"workflowmvp/examples/order"
	workerpb "workflowmvp/gen/workflow/worker"
	"workflowmvp/tests/pgtest"
	"workflowmvp/workflow"
	"workflowmvp/workflow/scheduler"
	"workflowmvp/workflow/worker"
)

type testEnv struct {
	wf       workflow.Service
	sched    *scheduler.Scheduler
	grpcAddr string
	httpURL  string
}

func startTestEnv(t *testing.T) *testEnv {
	t.Helper()
	pool := pgtest.NewPool(t, "workflow_example", "../../schema.sql")
	sched := scheduler.NewPostgres(pool)
	wf := workflow.NewService(sched)

	mCtx, mCancel := context.WithCancel(context.Background())
	mDone := make(chan error, 1)
	go func() { mDone <- sched.Run(mCtx, scheduler.RunConfig{PollInterval: 10 * time.Millisecond}) }()

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		mCancel()
		<-mDone
		t.Fatal(err)
	}
	grpcSrv := scheduler.NewWorkerServer(sched)
	gDone := make(chan error, 1)
	go func() { gDone <- grpcSrv.Serve(lis) }()

	biz := app.New(wf)
	biz.Register("order.fulfill", order.FulfillBuilder{})
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	httpSrv := httptest.NewServer((&app.HTTPServer{App: biz, WorkerStatus: sched, Log: quiet}).Handler())

	t.Cleanup(func() {
		httpSrv.Close()
		grpcSrv.GracefulStop()
		_ = lis.Close()
		if err := <-gDone; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Errorf("grpc serve: %v", err)
		}
		mCancel()
		if err := <-mDone; err != nil {
			t.Errorf("scheduler run: %v", err)
		}
	})

	return &testEnv{
		wf:       wf,
		sched:    sched,
		grpcAddr: lis.Addr().String(),
		httpURL:  httpSrv.URL,
	}
}

func startTestWorker(t *testing.T, grpcAddr string, slots int, handlers ...worker.Handler) {
	t.Helper()
	conn, err := grpc.NewClient(grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	wCtx, wCancel := context.WithCancel(context.Background())
	wDone := make(chan error, 1)
	go func() {
		wDone <- worker.Run(wCtx, workerpb.NewWorkerSchedulerClient(conn), slots, handlers...)
	}()
	t.Cleanup(func() {
		wCancel()
		if err := <-wDone; err != nil && !errors.Is(err, context.Canceled) {
			t.Errorf("worker run: %v", err)
		}
		_ = conn.Close()
	})
}

func TestFulfillHTTPExample(t *testing.T) {
	env := startTestEnv(t)
	startTestWorker(t, env.grpcAddr, 2, order.FulfillHandlers()...)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	workflowID, err := order.SubmitOrder(ctx, env.httpURL, wrapperspb.String("ord-http-1"))
	if err != nil {
		t.Fatalf("SubmitOrder: %v", err)
	}
	var out wrapperspb.StringValue
	res, err := order.WaitResult(ctx, env.httpURL, workflowID, 20*time.Millisecond, &out)
	if err != nil {
		t.Fatalf("WaitResult: %v", err)
	}
	if res.Status != "SUCCEEDED" || out.GetValue() != "dispatched:validated:ord-http-1" {
		t.Fatalf("WaitResult = (%+v, %q), want SUCCEEDED with dispatched:validated:ord-http-1", res, out.GetValue())
	}
}

func TestDynamicOrderDAGDegradationAndCancel(t *testing.T) {
	t.Run("all_settled_degrades_failed_coupon_and_completes_dispatch", func(t *testing.T) {
		env := startTestEnv(t)
		startTestWorker(t, env.grpcAddr, 4, order.PipelineHandlers(true)...)

		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()

		workflowID, err := order.SubmitDynamicOrderDAG(ctx, env.wf, order.OrderRequest{
			OrderID: "ord-dag-1",
			UserID:  "usr-1",
			VIP:     true,
		})
		if err != nil {
			t.Fatalf("SubmitDynamicOrderDAG: %v", err)
		}

		var res workflow.Result
		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) {
			res, err = env.wf.GetResult(ctx, workflowID)
			if err != nil {
				t.Fatalf("GetResult: %v", err)
			}
			if res.Status != workflow.Running {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		if res.Status != workflow.Succeeded {
			t.Fatalf("workflow %s status = %s (err=%q), want SUCCEEDED", workflowID, res.Status, res.ErrorMessage)
		}

		var dispatchOut struct {
			Dispatched bool `json:"dispatched"`
			Aggregate  struct {
				CouponApplied bool `json:"coupon_applied"`
				Inventory     struct {
					Reserved bool `json:"reserved"`
				} `json:"inventory"`
				Pricing struct {
					AmountCents int    `json:"amount_cents"`
					Engine      string `json:"engine"`
				} `json:"pricing"`
			} `json:"aggregate"`
		}
		if err := json.Unmarshal(res.Output.Data, &dispatchOut); err != nil {
			t.Fatalf("decode dispatch output %q: %v", string(res.Output.Data), err)
		}
		if !dispatchOut.Dispatched || dispatchOut.Aggregate.CouponApplied ||
			!dispatchOut.Aggregate.Inventory.Reserved ||
			dispatchOut.Aggregate.Pricing.AmountCents != 19900 || dispatchOut.Aggregate.Pricing.Engine != "v2" {
			t.Fatalf("unexpected dispatch output: %+v", dispatchOut)
		}

		detail, err := env.wf.Detail(ctx, workflowID)
		if err != nil {
			t.Fatalf("Detail: %v", err)
		}
		stepStatus := make(map[string]workflow.Status, len(detail.Steps))
		for _, s := range detail.Steps {
			stepStatus[s.Name] = s.Status
		}
		if stepStatus["coupon"] != workflow.Failed || stepStatus["aggregate"] != workflow.Succeeded || stepStatus["dispatch"] != workflow.Succeeded {
			t.Fatalf("unexpected step statuses: %v", stepStatus)
		}
	})

	t.Run("inspect_and_cancel_running_workflow", func(t *testing.T) {
		env := startTestEnv(t)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		workflowID, err := order.SubmitDynamicOrderDAG(ctx, env.wf, order.OrderRequest{
			OrderID: "ord-cancel-1",
			UserID:  "usr-2",
		})
		if err != nil {
			t.Fatalf("SubmitDynamicOrderDAG: %v", err)
		}

		var buf bytes.Buffer
		if err := order.InspectAndCancelIfNeeded(ctx, env.wf, workflowID, true, &buf); err != nil {
			t.Fatalf("InspectAndCancelIfNeeded: %v", err)
		}
		output := buf.String()
		if !strings.Contains(output, "ALL_SETTLED") || !strings.Contains(output, "Cancel requested: transitioned=true") {
			t.Fatalf("unexpected inspect output:\n%s", output)
		}

		res, err := env.wf.GetResult(ctx, workflowID)
		if err != nil || res.Status != workflow.Cancelled {
			t.Fatalf("workflow after cancel = (%+v, %v), want CANCELLED", res, err)
		}
	})
}
