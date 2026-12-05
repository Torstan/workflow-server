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
