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
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		return errors.New("DATABASE_URL required")
	}
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return err
	}
	defer pool.Close()
	sched := scheduler.NewPostgres(pool)
	wf := workflow.NewService(sched)

	runCfg := scheduler.RunConfig{PollInterval: time.Second}

	business := app.New(wf)
	business.Register("demo.process", demo.Builder{})
	business.Register("demo.async", demo.AsyncBuilder{})
	httpAPI := &app.HTTPServer{App: business}
	srv := newHTTPServer(getenv("HTTP_ADDR", ":8080"), httpAPI.Handler())
	listener, workerOptions, err := listenWorker(getenv("WORKER_GRPC_ADDR", "127.0.0.1:9090"), workertls.Files{
		Cert: os.Getenv("WORKER_GRPC_TLS_CERT"),
		Key:  os.Getenv("WORKER_GRPC_TLS_KEY"),
		CA:   os.Getenv("WORKER_GRPC_CLIENT_CA"),
	})
	if err != nil {
		return err
	}
	workerServer := scheduler.NewWorkerServer(sched, workerOptions...)

	errCh := make(chan error, 3)
	var serving sync.WaitGroup
	start := func(name string, fn func() error) {
		serving.Add(1)
		go func() {
			defer serving.Done()
			if err := fn(); err != nil {
				log.Printf("%s: %v", name, err)
				errCh <- err
				stop()
			}
		}()
	}
	start("scheduler", func() error { return sched.Run(ctx, runCfg) })
	start("worker gRPC server", func() error {
		if err := workerServer.Serve(listener); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			return err
		}
		return nil
	})
	start("http server", func() error {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	})

	<-ctx.Done()
	shutdownServers(30*time.Second, workerServer, srv)
	serving.Wait()

	select {
	case err := <-errCh:
		return err
	default:
		return nil
	}
}

// shutdownServers drains worker gRPC and HTTP concurrently under a single
// timeout so neither listener continues accepting traffic while the other stops.
func shutdownServers(timeout time.Duration, workerServer *grpc.Server, httpServer *http.Server) {
	sctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	stopForce := context.AfterFunc(sctx, workerServer.Stop)
	defer stopForce()

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		workerServer.GracefulStop()
	}()
	go func() {
		defer wg.Done()
		if err := httpServer.Shutdown(sctx); err != nil {
			log.Printf("http server shutdown: %v", err)
			_ = httpServer.Close()
		}
	}()
	wg.Wait()
}

func newHTTPServer(addr string, handler http.Handler) *http.Server {
	return &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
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

func getenv(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}
