package main

import (
	"context"
	"crypto/tls"
	"errors"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"workflowmvp/business/app"
	"workflowmvp/business/demo"
	"workflowmvp/cmd/internal/workertls"
	"workflowmvp/workflow"
	"workflowmvp/workflow/scheduler"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		log.Fatal("DATABASE_URL required")
	}
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()
	sched := scheduler.NewPostgres(pool)
	wf := workflow.NewService(sched)

	runCfg := scheduler.RunConfig{
		Owner: hostname(), PollInterval: time.Second, ClaimBatch: 10,
		LeaseDuration: 30 * time.Second, ReportRetry: 10 * time.Second,
	}

	business := app.New(wf)
	business.Register("demo.process", demo.Builder{})
	business.Register("demo.async", demo.AsyncBuilder{})
	notifier := app.NewNotifier()
	defer notifier.Close()
	watcher := app.NewCompletionWatcher(business, notifier)
	httpAPI := &app.HTTPServer{App: business, Watcher: watcher}
	srv := &http.Server{Addr: getenv("HTTP_ADDR", ":8080"), Handler: httpAPI.Handler()}
	listener, workerOptions, err := listenWorker(getenv("WORKER_GRPC_ADDR", "127.0.0.1:9090"), workertls.Files{
		Cert: os.Getenv("WORKER_GRPC_TLS_CERT"),
		Key:  os.Getenv("WORKER_GRPC_TLS_KEY"),
		CA:   os.Getenv("WORKER_GRPC_CLIENT_CA"),
	})
	if err != nil {
		log.Fatalf("worker gRPC listener: %v", err)
	}
	workerServer := scheduler.NewWorkerServer(sched, workerOptions...)

	var serving sync.WaitGroup
	serving.Add(4)
	go func() {
		defer serving.Done()
		if err := sched.Run(ctx, runCfg); err != nil {
			log.Printf("scheduler: %v", err)
			stop()
		}
	}()
	go func() {
		defer serving.Done()
		watcher.Run(ctx)
	}()
	go func() {
		defer serving.Done()
		if err := workerServer.Serve(listener); err != nil {
			log.Printf("worker gRPC server: %v", err)
			stop()
		}
	}()
	go func() {
		defer serving.Done()
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Printf("http server: %v", err)
			stop()
		}
	}()

	<-ctx.Done()
	sctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	// Let in-flight RPCs finish their database work before closing the pool.
	forceStop := time.AfterFunc(30*time.Second, workerServer.Stop)
	workerServer.GracefulStop()
	forceStop.Stop()
	_ = srv.Shutdown(sctx)
	serving.Wait()
}

func listenWorker(address string, files workertls.Files) (net.Listener, []grpc.ServerOption, error) {
	addr, err := net.ResolveTCPAddr("tcp", address)
	if err != nil {
		return nil, nil, err
	}
	cert, ca, err := files.Load()
	if err != nil {
		return nil, nil, err
	}
	if cert == nil && !addr.IP.IsLoopback() {
		return nil, nil, errors.New("non-loopback address requires mutual TLS (WORKER_GRPC_TLS_CERT, WORKER_GRPC_TLS_KEY, WORKER_GRPC_CLIENT_CA)")
	}
	var options []grpc.ServerOption
	if cert != nil {
		options = append(options, grpc.Creds(credentials.NewTLS(&tls.Config{
			MinVersion:   tls.VersionTLS12,
			Certificates: []tls.Certificate{*cert},
			ClientAuth:   tls.RequireAndVerifyClientCert,
			ClientCAs:    ca,
		})))
	}
	listener, err := net.ListenTCP("tcp", addr)
	if err != nil {
		return nil, nil, err
	}
	return listener, options, nil
}

func hostname() string { h, _ := os.Hostname(); return h }
func getenv(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}
