package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"

	"workflow-server/business/app"
	"workflow-server/web"
	"workflow-server/workflow/scheduler"
)

const (
	defaultWorkflowRetention = 7 * 24 * time.Hour
	dbPingTimeout            = 5 * time.Second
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
	retention, err := parseWorkflowRetention(os.Getenv("WORKFLOW_RETENTION"))
	if err != nil {
		return err
	}
	poolCfg, err := parsePoolConfig(dsn)
	if err != nil {
		return err
	}
	workerAddr, workerOptions, err := prepareWorkerListener(
		getenv("WORKER_GRPC_ADDR", "127.0.0.1:9090"),
		os.Getenv("WORKER_GRPC_TLS_CERT"), os.Getenv("WORKER_GRPC_TLS_KEY"), os.Getenv("WORKER_GRPC_CLIENT_CA"),
	)
	if err != nil {
		return err
	}
	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		return err
	}
	defer pool.Close()
	pingCtx, cancelPing := context.WithTimeout(ctx, dbPingTimeout)
	err = pool.Ping(pingCtx)
	cancelPing()
	if err != nil {
		return fmt.Errorf("database ping: %w", err)
	}
	listener, err := net.ListenTCP("tcp", workerAddr)
	if err != nil {
		return err
	}
	sched := scheduler.NewPostgres(pool)
	srv := &http.Server{
		Addr:              getenv("HTTP_ADDR", ":8080"),
		Handler:           (&app.HTTPServer{Workflow: sched, WorkerStatus: sched, WebUI: web.Handler()}).Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		IdleTimeout:       60 * time.Second,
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
	start("scheduler", func() error {
		return sched.Run(ctx, scheduler.RunConfig{PollInterval: time.Second, WorkflowRetention: retention})
	})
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

func prepareWorkerListener(address, certFile, keyFile, caFile string) (*net.TCPAddr, []grpc.ServerOption, error) {
	addr, err := net.ResolveTCPAddr("tcp", address)
	if err != nil {
		return nil, nil, err
	}
	if certFile == "" && keyFile == "" && caFile == "" {
		if !addr.IP.IsLoopback() {
			return nil, nil, errors.New("non-loopback address requires mutual TLS (WORKER_GRPC_TLS_CERT, WORKER_GRPC_TLS_KEY, WORKER_GRPC_CLIENT_CA)")
		}
		return addr, nil, nil
	}
	if certFile == "" || keyFile == "" || caFile == "" {
		return nil, nil, errors.New("certificate, key and CA files must be configured together")
	}
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, nil, fmt.Errorf("load TLS key pair: %w", err)
	}
	pem, err := os.ReadFile(caFile)
	if err != nil {
		return nil, nil, fmt.Errorf("read TLS CA: %w", err)
	}
	ca := x509.NewCertPool()
	if !ca.AppendCertsFromPEM(pem) {
		return nil, nil, errors.New("TLS CA file contains no valid certificates")
	}
	return addr, []grpc.ServerOption{grpc.Creds(credentials.NewTLS(&tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{cert},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    ca,
	}))}, nil
}

func parseWorkflowRetention(raw string) (time.Duration, error) {
	if raw == "" {
		return defaultWorkflowRetention, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d < 0 {
		return 0, fmt.Errorf("invalid WORKFLOW_RETENTION %q: must be a non-negative duration (or 0 to disable)", raw)
	}
	return d, nil
}

func parsePoolConfig(dsn string) (*pgxpool.Config, error) {
	rawCfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	if _, hasMax := rawCfg.RuntimeParams["pool_max_conns"]; !hasMax {
		cfg.MaxConns = int32(max(16, 4*runtime.NumCPU()))
	}
	if cfg.ConnConfig.RuntimeParams == nil {
		cfg.ConnConfig.RuntimeParams = make(map[string]string, 3)
	}
	for k, v := range map[string]string{
		"statement_timeout":                   "30s",
		"lock_timeout":                        "5s",
		"idle_in_transaction_session_timeout": "30s",
	} {
		found := false
		for existing := range cfg.ConnConfig.RuntimeParams {
			if strings.EqualFold(existing, k) {
				found = true
				break
			}
		}
		if !found {
			cfg.ConnConfig.RuntimeParams[k] = v
		}
	}
	return cfg, nil
}

func getenv(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}
