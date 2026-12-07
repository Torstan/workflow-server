package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"
	"unicode/utf8"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/anypb"

	"workflow-server/examples/order"
	workerpb "workflow-server/gen/workflow/worker"
	"workflow-server/workflow/worker"
)

const (
	stepSummaryLogPrefix  = "[STEP_SUMMARY]"
	maxLoggedPayloadBytes = 512
)

func main() {
	log.SetFlags(log.LstdFlags | log.Lmicroseconds)

	schedulerAddr := flag.String("scheduler", getenv("SCHEDULER_ADDR", "127.0.0.1:9090"), "Scheduler gRPC address")
	slots := flag.Int("slots", 8, "maximum concurrent task slots")
	failCoupon := flag.Bool("fail-coupon", false, "force order.coupon to fail to demonstrate ALL_SETTLED degradation")
	certFile := flag.String("tls-cert", os.Getenv("WORKER_TLS_CERT"), "worker client TLS certificate PEM")
	keyFile := flag.String("tls-key", os.Getenv("WORKER_TLS_KEY"), "worker client TLS private key PEM")
	caFile := flag.String("tls-ca", os.Getenv("SCHEDULER_TLS_CA"), "scheduler server TLS CA PEM")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	conn, err := dialScheduler(*schedulerAddr, *certFile, *keyFile, *caFile)
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()

	handlers := withSummaryLog(log.Printf, order.PipelineHandlers(*failCoupon))
	if err := worker.Run(ctx, workerpb.NewWorkerSchedulerClient(conn), *slots, handlers...); err != nil && !errors.Is(err, context.Canceled) {
		log.Fatal(err)
	}
}

func withSummaryLog(logf func(string, ...any), handlers []worker.Handler) []worker.Handler {
	wrapped := make([]worker.Handler, len(handlers))
	for i, h := range handlers {
		exec := h.Execute
		taskType, taskVersion := h.TaskType, h.TaskVersion
		h.Execute = func(ctx context.Context, task *workerpb.AssignedTask) (*anypb.Any, error) {
			start := time.Now()
			out, err := exec(ctx, task)
			elapsed := time.Since(start).Round(time.Microsecond)
			if err != nil {
				status := "FAILED"
				if ctx.Err() != nil {
					status = "CANCELLED"
				}
				logf("%s workflow=%s step=%s type=%s/v%d status=%s duration=%s reason=%q",
					stepSummaryLogPrefix, task.GetWorkflowId(), task.GetStepName(), taskType, taskVersion, status, elapsed, err.Error())
				return out, err
			}
			logf("%s workflow=%s step=%s type=%s/v%d status=SUCCEEDED duration=%s %s",
				stepSummaryLogPrefix, task.GetWorkflowId(), task.GetStepName(), taskType, taskVersion, elapsed, formatOutputSummary(out))
			return out, nil
		}
		wrapped[i] = h
	}
	return wrapped
}

func formatOutputSummary(out *anypb.Any) string {
	if out == nil {
		return "output=<none>"
	}
	data := out.GetValue()
	if !utf8.Valid(data) {
		return fmt.Sprintf("type_url=%s payload=<%d bytes>", out.GetTypeUrl(), len(data))
	}
	if len(data) > maxLoggedPayloadBytes {
		cut := maxLoggedPayloadBytes
		for cut > 0 && !utf8.RuneStart(data[cut]) {
			cut--
		}
		return fmt.Sprintf("type_url=%s payload=%s...(truncated,%d bytes)", out.GetTypeUrl(), string(data[:cut]), len(data))
	}
	return fmt.Sprintf("type_url=%s payload=%s", out.GetTypeUrl(), string(data))
}

func dialScheduler(addr, certFile, keyFile, caFile string) (*grpc.ClientConn, error) {
	if certFile == "" && keyFile == "" && caFile == "" {
		return grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	}
	if certFile == "" || keyFile == "" || caFile == "" {
		return nil, errors.New("tls-cert, tls-key, and tls-ca must all be set together")
	}
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, err
	}
	caPEM, err := os.ReadFile(caFile)
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		return nil, errors.New("invalid scheduler CA pem")
	}
	return grpc.NewClient(addr, grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{cert},
		RootCAs:      pool,
	})))
}

func getenv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
