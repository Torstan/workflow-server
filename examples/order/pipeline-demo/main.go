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

	"github.com/jackc/pgx/v5/pgxpool"

	"workflowmvp/examples/order"
	"workflowmvp/workflow"
	"workflowmvp/workflow/scheduler"
)

func main() {
	orderID := flag.String("order-id", "ord-1001", "business order ID")
	userID := flag.String("user-id", "usr-42", "business user ID")
	vip := flag.Bool("vip", true, "submit with VIP priority")
	cancelNow := flag.Bool("cancel", false, "cancel immediately after submitting to demonstrate wf.Cancel")
	pollInterval := flag.Duration("poll-interval", 200*time.Millisecond, "workflow status poll interval")
	timeout := flag.Duration("timeout", 2*time.Minute, "overall wait timeout")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()

	if err := run(ctx, order.OrderRequest{OrderID: *orderID, UserID: *userID, VIP: *vip}, *cancelNow, *pollInterval); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, req order.OrderRequest, cancelNow bool, pollInterval time.Duration) error {
	if pollInterval <= 0 {
		return errors.New("poll-interval must be > 0")
	}
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		return errors.New("DATABASE_URL required")
	}
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return err
	}
	defer pool.Close()

	wf := workflow.NewService(scheduler.NewPostgres(pool))
	workflowID, err := order.SubmitDynamicOrderDAG(ctx, wf, req)
	if err != nil {
		return fmt.Errorf("submit dynamic order DAG: %w", err)
	}
	fmt.Printf("SUBMITTED workflow=%s order_id=%s vip=%t\n", workflowID, req.OrderID, req.VIP)

	if cancelNow {
		return order.InspectAndCancelIfNeeded(ctx, wf, workflowID, true, os.Stdout)
	}

	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()
	for {
		res, err := wf.GetResult(ctx, workflowID)
		if err != nil {
			return err
		}
		if res.Status == workflow.Succeeded || res.Status == workflow.Failed || res.Status == workflow.Cancelled {
			if err := order.InspectAndCancelIfNeeded(ctx, wf, workflowID, false, os.Stdout); err != nil {
				return err
			}
			fmt.Printf("TERMINAL status=%s error=%q type_url=%s payload=%s\n",
				res.Status, res.ErrorMessage, res.Output.TypeURL, string(res.Output.Data))
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}
