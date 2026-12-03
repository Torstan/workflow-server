package main_test

import (
	"bytes"
	"context"
	"net"
	"os/exec"
	"path/filepath"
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
	pulling := make(chan struct{}, 1)
	heartbeat := make(chan struct{}, 1)
	srv := grpc.NewServer(grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
		if err := stream.RecvMsg(new(emptypb.Empty)); err != nil {
			return err
		}
		method, _ := grpc.MethodFromServerStream(stream)
		switch method {
		case "/workflow.worker.WorkerScheduler/PullTask":
			select {
			case pulling <- struct{}{}:
			default:
			}
			<-stream.Context().Done()
			return stream.Context().Err()
		case "/workflow.worker.WorkerScheduler/Heartbeat":
			select {
			case heartbeat <- struct{}{}:
			default:
			}
		}
		return stream.SendMsg(new(emptypb.Empty))
	}))
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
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
	for _, event := range []<-chan struct{}{pulling, heartbeat} {
		select {
		case <-event:
		case <-ctx.Done():
			t.Fatal("the worker did not pull and send its heartbeat")
		}
	}
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Wait(); err != nil || stderr.Len() != 0 {
		t.Fatalf("SIGTERM should exit cleanly: %v, stderr: %s", err, stderr.Bytes())
	}
}
