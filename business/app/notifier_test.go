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
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"workflowmvp/workflow"
)

func TestNotifierReusesHTTPConnectionsWithResponseBody(t *testing.T) {
	var newConns atomic.Int32
	receiver := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("accepted"))
	}))
	receiver.Config.ConnState = func(_ net.Conn, st http.ConnState) {
		if st == http.StateNew {
			newConns.Add(1)
		}
	}
	receiver.Start()
	t.Cleanup(receiver.Close)

	notifier := &Notifier{HTTP: receiver.Client(), conns: map[string]*grpcConnEntry{}}
	t.Cleanup(notifier.Close)
	cb := CallbackSpec{Kind: CallbackHTTP, Target: receiver.URL}
	for range 2 {
		if err := notifier.Send(context.Background(), cb, "wf-1", workflow.Result{Status: workflow.Succeeded}); err != nil {
			t.Fatal(err)
		}
	}
	if got := newConns.Load(); got != 1 {
		t.Fatalf("new HTTP connections opened = %d, want 1", got)
	}
}

func TestNotifierGRPCBoundCloseAndEnvelope(t *testing.T) {
	output := &anypb.Any{TypeUrl: "type.googleapis.com/demo.FormatOutput", Value: []byte("\x0a\x04done")}
	var wantMethod atomic.Pointer[string]
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer(grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
		if want := wantMethod.Load(); want != nil {
			if m, _ := grpc.MethodFromServerStream(stream); m != *want {
				t.Errorf("callback method=%q, want %q", m, *want)
			}
			got := new(anypb.Any)
			if err := stream.RecvMsg(got); err != nil {
				return err
			}
			if !proto.Equal(got, output) {
				t.Errorf("callback output=%v, want %v", got, output)
			}
		}
		return stream.SendMsg(&anypb.Any{})
	}))
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)

	notifier := NewNotifier()
	res := workflow.Result{Status: workflow.Succeeded, Output: workflow.ProtoEnvelope{TypeURL: output.TypeUrl, Data: output.Value}}
	for _, tc := range []struct{ method, want string }{
		{"", "/workflow.worker.Callback/Report"},
		{"/demo.ResultReceiver/Receive", "/demo.ResultReceiver/Receive"},
	} {
		wantMethod.Store(&tc.want)
		if err := notifier.Send(context.Background(), CallbackSpec{Kind: CallbackGRPC, Target: lis.Addr().String(), Method: tc.method, Insecure: true}, "wf", res); err != nil {
			t.Fatal(err)
		}
	}

	wantMethod.Store(nil)
	for i := range 70 {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		_ = notifier.Send(ctx, CallbackSpec{Kind: CallbackGRPC, Target: fmt.Sprintf("127.0.0.1:%d", 10000+i), Insecure: true}, "wf", res)
		cancel()
	}
	notifier.mu.Lock()
	cached := len(notifier.conns)
	notifier.mu.Unlock()
	if cached > 64 {
		t.Fatalf("cached gRPC connections = %d, want <= 64", cached)
	}

	notifier.Close()
	if err := notifier.Send(context.Background(), CallbackSpec{Kind: CallbackGRPC, Target: lis.Addr().String(), Insecure: true}, "wf", res); err == nil {
		t.Fatal("Send succeeded after Notifier.Close")
	}
}
