package main

import (
	"context"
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
