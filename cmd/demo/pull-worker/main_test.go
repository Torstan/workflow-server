package main_test

import (
	"bytes"
	"context"
	"net"
	"os/exec"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/emptypb"
)

// A slow pull must not prevent the process from sending its one-second heartbeat.
func TestWorkerHeartbeatsWhilePullIsBlocked(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "worker")
	if out, err := exec.Command("go", "build", "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("build the worker entry point: %v\n%s", err, out)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	pulling := make(chan time.Time, 1)
	heartbeat := make(chan time.Time, 1)
	var blockedPulls atomic.Int32
	srv := grpc.NewServer(grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
		if err := stream.RecvMsg(new(emptypb.Empty)); err != nil {
			return err
		}
		method, _ := grpc.MethodFromServerStream(stream)
		switch method {
		case "/workflow.worker.WorkerScheduler/PullTask":
			started := time.Now()
			blockedPulls.Add(1)
			defer blockedPulls.Add(-1)
			select {
			case pulling <- started:
			default:
			}
			<-stream.Context().Done()
			return stream.Context().Err()
		case "/workflow.worker.WorkerScheduler/Heartbeat":
			if blockedPulls.Load() > 0 {
				select {
				case heartbeat <- time.Now():
				default:
				}
			}
		}
		return stream.SendMsg(new(emptypb.Empty))
	}))
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)
	ctx, cancel := context.WithCancel(context.Background())
	cmd := exec.CommandContext(ctx, bin, "-scheduler", lis.Addr().String())
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		cancel()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cancel()
		if cmd.ProcessState == nil {
			_ = cmd.Wait()
		}
	})
	var started time.Time
	select {
	case started = <-pulling:
	case <-time.After(30 * time.Second):
		t.Fatal("worker did not start PullTask within 30s")
	}
	const window = 5 * time.Second
	deadline := started.Add(window)
	var received time.Time
	select {
	case received = <-heartbeat:
	case <-time.After(time.Until(deadline)):
		// The receiver can wake after the deadline with an on-time RPC already queued.
		select {
		case received = <-heartbeat:
		default:
			t.Fatal("no Heartbeat within 5s while PullTask was blocked")
		}
	}
	if received.After(deadline) {
		t.Fatalf("Heartbeat arrived %v after PullTask started, want within %v", received.Sub(started), window)
	}
	stopWorker := time.AfterFunc(window, cancel)
	defer stopWorker.Stop()
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Wait(); err != nil || stderr.Len() != 0 {
		t.Fatalf("SIGTERM should exit cleanly: %v, stderr: %s", err, stderr.Bytes())
	}
}
