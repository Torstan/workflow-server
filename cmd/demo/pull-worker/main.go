package main

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"workflowmvp/cmd/internal/workertls"
	demopb "workflowmvp/gen/demo"
	workerpb "workflowmvp/gen/workflow/worker"
	"workflowmvp/workflow/worker"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/anypb"
)

func main() {
	scheduler := flag.String("scheduler", "127.0.0.1:9090", "Scheduler gRPC address")
	slots := flag.Int("slots", 2, "maximum concurrent executions")
	var tlsFiles workertls.Files
	flag.StringVar(&tlsFiles.Cert, "tls-cert", "", "worker TLS certificate file")
	flag.StringVar(&tlsFiles.Key, "tls-key", "", "worker TLS private key file")
	flag.StringVar(&tlsFiles.CA, "tls-ca", "", "Scheduler TLS CA file")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := serve(ctx, *scheduler, *slots, tlsFiles); err != nil && !errors.Is(err, context.Canceled) {
		log.Fatal(err)
	}
}

func serve(ctx context.Context, address string, slots int, tlsFiles workertls.Files) error {
	cert, ca, err := tlsFiles.Load()
	if err != nil {
		return fmt.Errorf("worker TLS configuration: %w", err)
	}
	transport := insecure.NewCredentials()
	if cert != nil {
		transport = credentials.NewTLS(&tls.Config{
			MinVersion:   tls.VersionTLS12,
			Certificates: []tls.Certificate{*cert},
			RootCAs:      ca,
		})
	} else {
		addr, err := net.ResolveTCPAddr("tcp", address)
		if err != nil {
			return fmt.Errorf("resolve Scheduler address: %w", err)
		}
		if !addr.IP.IsLoopback() {
			return errors.New("non-loopback Scheduler requires mutual TLS (-tls-cert, -tls-key, -tls-ca)")
		}
		// Dial the same resolved address that passed the loopback check.
		address = addr.String()
	}
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(transport))
	if err != nil {
		return err
	}
	defer conn.Close()
	return worker.Run(ctx, workerpb.NewWorkerSchedulerClient(conn), slots,
		worker.Handler{TaskType: "demo_http", TaskVersion: 1, Execute: enrich},
		worker.Handler{TaskType: "demo_grpc", TaskVersion: 1, Execute: format},
		worker.Handler{TaskType: "enrich", TaskVersion: 1, Execute: enrich},
		worker.Handler{TaskType: "format", TaskVersion: 1, Execute: format},
	)
}

func enrich(_ context.Context, task *workerpb.AssignedTask) (*anypb.Any, error) {
	var in demopb.EnrichInput
	if err := task.GetInput().UnmarshalTo(&in); err != nil {
		return nil, fmt.Errorf("decode enrich input: %w", err)
	}
	return anypb.New(&demopb.EnrichOutput{Text: strings.TrimSpace(in.GetText()) + in.GetSuffix()})
}

func format(_ context.Context, task *workerpb.AssignedTask) (*anypb.Any, error) {
	var in demopb.FormatInput
	if err := task.GetInput().UnmarshalTo(&in); err != nil {
		return nil, fmt.Errorf("decode format input: %w", err)
	}
	return anypb.New(&demopb.FormatOutput{Text: "[grpc:" + strings.TrimSpace(in.GetText()) + "]"})
}
