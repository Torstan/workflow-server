package main

import (
	"bytes"
	"context"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	workerpb "workflowmvp/gen/workflow/worker"
)

func TestRunAppProcess(t *testing.T) {
	if os.Getenv("TEST_RUN_WORKFLOW_APP") == "1" {
		main()
	}
}

func runAppProcess(t *testing.T, timeout time.Duration, env ...string) ([]byte, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestRunAppProcess$")
	cmd.Env = append(append(os.Environ(), "TEST_RUN_WORKFLOW_APP=1", "DATABASE_URL=postgres://127.0.0.1:1/workflow_test"), env...)
	out, err := cmd.CombinedOutput()
	if ctx.Err() != nil {
		t.Fatalf("process timed out: %v\n%s", ctx.Err(), out)
	}
	return out, err
}

func TestWorkerListenerRejectsPlaintextOutsideLoopback(t *testing.T) {
	out, err := runAppProcess(t, time.Second,
		"HTTP_ADDR=127.0.0.1:0", "WORKER_GRPC_ADDR=:0",
		"WORKER_GRPC_TLS_CERT=", "WORKER_GRPC_TLS_KEY=", "WORKER_GRPC_CLIENT_CA=",
	)
	if err == nil || !strings.Contains(string(out), "non-loopback address requires mutual TLS") {
		t.Fatalf("expected startup to reject plaintext listener, got %v: %s", err, out)
	}
}

func TestMainExitsNonZeroWhenHTTPPortOccupied(t *testing.T) {
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Close()

	if out, err := runAppProcess(t, 5*time.Second, "HTTP_ADDR="+occupied.Addr().String(), "WORKER_GRPC_ADDR=127.0.0.1:0"); err == nil {
		t.Fatalf("expected non-zero exit when HTTP_ADDR is occupied, got exit 0:\n%s", out)
	}
}

func TestMainExitsZeroOnSIGTERM(t *testing.T) {
	probe, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	httpAddr := probe.Addr().String()
	_ = probe.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestRunAppProcess$")
	cmd.Env = append(os.Environ(),
		"TEST_RUN_WORKFLOW_APP=1",
		"DATABASE_URL=postgres://127.0.0.1:1/workflow_test",
		"HTTP_ADDR="+httpAddr,
		"WORKER_GRPC_ADDR=127.0.0.1:0",
	)
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		conn, dialErr := net.DialTimeout("tcp", httpAddr, 50*time.Millisecond)
		if dialErr == nil {
			_ = conn.Close()
			break
		}
		if time.Now().After(deadline) {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
			t.Fatalf("app did not start listening on %s before deadline:\n%s", httpAddr, out.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Wait(); err != nil {
		t.Fatalf("expected exit 0 on SIGTERM, got %v:\n%s", err, out.String())
	}
}

type blockingWorkerServer struct {
	workerpb.UnimplementedWorkerSchedulerServer
	entered chan struct{}
	release chan struct{}
}

func (b *blockingWorkerServer) Heartbeat(ctx context.Context, _ *workerpb.HeartbeatRequest) (*workerpb.HeartbeatResponse, error) {
	close(b.entered)
	select {
	case <-b.release:
		return &workerpb.HeartbeatResponse{}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestShutdownServersDrainsConcurrentlyAndEnforcesSingleTimeout(t *testing.T) {
	grpcLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	grpcSrv := grpc.NewServer()
	blocker := &blockingWorkerServer{entered: make(chan struct{}), release: make(chan struct{})}
	workerpb.RegisterWorkerSchedulerServer(grpcSrv, blocker)
	grpcDone := make(chan error, 1)
	go func() { grpcDone <- grpcSrv.Serve(grpcLis) }()
	t.Cleanup(func() {
		grpcSrv.Stop()
		<-grpcDone
	})

	httpLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	httpSrv := newHTTPServer(httpLis.Addr().String(), http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	httpDone := make(chan error, 1)
	go func() { httpDone <- httpSrv.Serve(httpLis) }()
	t.Cleanup(func() {
		_ = httpSrv.Close()
		<-httpDone
	})

	conn, err := grpc.NewClient("passthrough:///"+grpcLis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	rpcCtx, cancelRPC := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelRPC()
	rpcDone := make(chan error, 1)
	go func() {
		_, err := workerpb.NewWorkerSchedulerClient(conn).Heartbeat(rpcCtx, &workerpb.HeartbeatRequest{InstanceId: "w1"})
		rpcDone <- err
	}()
	select {
	case <-blocker.entered:
	case err := <-rpcDone:
		t.Fatalf("Heartbeat returned before entering handler: %v", err)
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for Heartbeat to reach gRPC server")
	}

	shutdownDone := make(chan struct{})
	go func() {
		shutdownServers(400*time.Millisecond, grpcSrv, httpSrv)
		close(shutdownDone)
	}()

	// HTTP listener must stop accepting new connections while gRPC is still draining.
	client := &http.Client{Timeout: 100 * time.Millisecond}
	var stopped bool
	deadline := time.Now().Add(250 * time.Millisecond)
	for time.Now().Before(deadline) {
		resp, reqErr := client.Get("http://" + httpLis.Addr().String() + "/ping")
		if reqErr != nil {
			stopped = true
			break
		}
		_ = resp.Body.Close()
		time.Sleep(10 * time.Millisecond)
	}
	if !stopped {
		close(blocker.release)
		<-shutdownDone
		t.Fatalf("HTTP server kept accepting new requests while gRPC GracefulStop was draining")
	}
	select {
	case <-shutdownDone:
		t.Fatalf("shutdownServers finished before gRPC timeout while verifying concurrent HTTP stop")
	default:
	}

	// Single timeout force-stops the stuck gRPC server promptly without needing blocker.release.
	select {
	case <-shutdownDone:
	case <-time.After(2 * time.Second):
		close(blocker.release)
		t.Fatalf("shutdownServers did not enforce timeout on stuck gRPC server")
	}
	<-rpcDone
}
