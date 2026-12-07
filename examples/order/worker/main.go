package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"

	"workflowmvp/examples/order"
	workerpb "workflowmvp/gen/workflow/worker"
	"workflowmvp/workflow/worker"
)

func main() {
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

	handlers := append(order.PipelineHandlers(*failCoupon), order.FulfillHandlers()...)
	if err := worker.Run(ctx, workerpb.NewWorkerSchedulerClient(conn), *slots, handlers...); err != nil && !errors.Is(err, context.Canceled) {
		log.Fatal(err)
	}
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
