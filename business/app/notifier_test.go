package app

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/anypb"
	"workflowmvp/workflow"
)

func TestNotifierReusesHTTPConnectionsWithResponseBody(t *testing.T) {
	var newConns atomic.Int32
	receiver := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("accepted"))
	}))
	receiver.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			newConns.Add(1)
		}
	}
	receiver.Start()
	t.Cleanup(receiver.Close)

	notifier := &Notifier{HTTP: receiver.Client(), conns: map[string]*grpcConnEntry{}}
	t.Cleanup(notifier.Close)
	cb := CallbackSpec{Kind: CallbackHTTP, Target: receiver.URL}
	res := workflow.Result{Status: workflow.Succeeded}

	for range 2 {
		if err := notifier.Send(context.Background(), cb, "wf-1", res); err != nil {
			t.Fatal(err)
		}
	}
	if got := newConns.Load(); got != 1 {
		t.Fatalf("new HTTP connections opened = %d, want 1 (connection reuse failed)", got)
	}
}

func TestNotifierBoundsGRPCCacheAndRejectsAfterClose(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer(grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
		return stream.SendMsg(&anypb.Any{})
	}))
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)

	notifier := NewNotifier()
	// Populate more targets than the bounded cache limit.
	for i := range 70 {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		target := fmt.Sprintf("127.0.0.1:%d", 10000+i)
		if i == 0 {
			target = lis.Addr().String()
		}
		_ = notifier.Send(ctx, CallbackSpec{Kind: CallbackGRPC, Target: target, Insecure: true}, "wf", workflow.Result{Status: workflow.Succeeded})
		cancel()
	}
	notifier.mu.Lock()
	cached := len(notifier.conns)
	notifier.mu.Unlock()
	if cached > 64 {
		t.Fatalf("cached gRPC connections = %d, want <= 64", cached)
	}

	notifier.Close()
	if err := notifier.Send(context.Background(), CallbackSpec{Kind: CallbackGRPC, Target: lis.Addr().String(), Insecure: true}, "wf", workflow.Result{Status: workflow.Succeeded}); err == nil {
		t.Fatal("Send succeeded after Notifier.Close")
	}
}
