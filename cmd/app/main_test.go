package main

import (
	"context"
	"net"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

func TestWorkerListenerRejectsPlaintextOutsideLoopback(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestRunAppProcess$")
	cmd.Env = append(os.Environ(),
		"TEST_RUN_WORKFLOW_APP=1",
		"DATABASE_URL=postgres://127.0.0.1:1/workflow_listener_test",
		"HTTP_ADDR=127.0.0.1:0",
		"WORKER_GRPC_ADDR=:0",
		"WORKER_GRPC_TLS_CERT=",
		"WORKER_GRPC_TLS_KEY=",
		"WORKER_GRPC_CLIENT_CA=",
	)
	out, err := cmd.CombinedOutput()
	if ctx.Err() != nil || err == nil || !strings.Contains(string(out), "non-loopback address requires mutual TLS") {
		t.Fatalf("expected startup to reject the plaintext listener, got %v: %s", err, out)
	}
}

func TestRunAppProcess(t *testing.T) {
	if os.Getenv("TEST_RUN_WORKFLOW_APP") == "1" {
		main()
	}
}

func TestMainExitsNonZeroWhenHTTPPortOccupied(t *testing.T) {
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestRunAppProcess$")
	cmd.Env = append(os.Environ(),
		"TEST_RUN_WORKFLOW_APP=1",
		"DATABASE_URL=postgres://127.0.0.1:1/workflow_port_test",
		"HTTP_ADDR="+occupied.Addr().String(),
		"WORKER_GRPC_ADDR=127.0.0.1:0",
	)
	out, err := cmd.CombinedOutput()
	if ctx.Err() != nil {
		t.Fatalf("process timed out: %v\n%s", ctx.Err(), out)
	}
	if err == nil {
		t.Fatalf("expected non-zero exit when HTTP_ADDR is occupied, got exit 0:\n%s", out)
	}
}

func TestNewHTTPServerSetsTimeouts(t *testing.T) {
	srv := newHTTPServer("127.0.0.1:0", nil)
	if srv.ReadHeaderTimeout != 5*time.Second || srv.ReadTimeout != 30*time.Second || srv.IdleTimeout != 60*time.Second {
		t.Fatalf("server timeouts = (ReadHeader=%v Read=%v Idle=%v), want (5s, 30s, 60s)",
			srv.ReadHeaderTimeout, srv.ReadTimeout, srv.IdleTimeout)
	}
}
