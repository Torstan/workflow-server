package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"workflow-server/examples/order"
	"workflow-server/examples/order/orderpb"
)

func main() {
	serverURL := flag.String("server", getenv("WORKFLOW_SERVER_URL", "http://127.0.0.1:8080"), "workflow HTTP server base URL")
	orderID := flag.String("order-id", "ord-1001", "business order ID")
	userID := flag.String("user-id", "usr-42", "business user ID")
	vip := flag.Bool("vip", true, "submit with VIP priority")
	cancelNow := flag.Bool("cancel", false, "cancel immediately after submitting to demonstrate POST /v1/workflows/{id}/cancel")
	pollInterval := flag.Duration("poll-interval", 200*time.Millisecond, "workflow status poll interval")
	timeout := flag.Duration("timeout", 2*time.Minute, "overall wait timeout")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()

	req := &orderpb.OrderRequest{
		OrderId: *orderID,
		UserId:  *userID,
		Vip:     *vip,
	}
	if err := run(ctx, *serverURL, req, *cancelNow, *pollInterval); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, serverURL string, req *orderpb.OrderRequest, cancelNow bool, pollInterval time.Duration) error {
	if pollInterval <= 0 {
		return errors.New("poll-interval must be > 0")
	}
	def, err := order.BuildDynamicOrderDAG(req)
	if err != nil {
		return fmt.Errorf("build dynamic order DAG: %w", err)
	}
	workflowID, err := order.CreateWorkflow(ctx, serverURL, def)
	if err != nil {
		return fmt.Errorf("create dynamic order DAG: %w", err)
	}
	fmt.Printf("SUBMITTED workflow=%s order_id=%s vip=%t\n", workflowID, req.GetOrderId(), req.GetVip())

	if cancelNow {
		detail, err := order.GetWorkflowDetail(ctx, serverURL, workflowID)
		if err != nil {
			return err
		}
		order.PrintWorkflowDetail(os.Stdout, detail)
		if detail.Status == "RUNNING" {
			cancelled, err := order.CancelWorkflow(ctx, serverURL, workflowID)
			if err != nil {
				return err
			}
			fmt.Printf("Cancel requested: transitioned=%v\n", cancelled)
		}
		return nil
	}

	var dispatch orderpb.DispatchResult
	res, err := order.WaitResult(ctx, serverURL, workflowID, pollInterval, &dispatch)
	if err != nil {
		return err
	}
	detail, err := order.GetWorkflowDetail(ctx, serverURL, workflowID)
	if err != nil {
		return err
	}
	order.PrintWorkflowDetail(os.Stdout, detail)
	var typeURL, payload string
	if res.Result != nil {
		typeURL = res.Result.TypeURL
		payload = order.FormatPayload(res.Result.TypeURL, res.Result.Payload)
	}
	fmt.Printf("TERMINAL status=%s error=%q type_url=%s payload=%s\n",
		res.Status, res.ErrorMessage, typeURL, payload)
	return nil
}

func getenv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
