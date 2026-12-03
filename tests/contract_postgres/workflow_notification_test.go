package contract_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	api "workflowmvp/tests/contract"
)

func TestWorkflowNotificationRetriesUntilAccepted(t *testing.T) {
	f := newWorkflowNotificationFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	type delivery struct {
		method string
		header http.Header
		body   []byte
	}
	deliveries := make(chan delivery, 2)
	var attempts atomic.Int32
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read callback body: %v", err)
		}
		if attempts.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
		} else {
			w.WriteHeader(http.StatusNoContent)
		}
		select {
		case deliveries <- delivery{method: r.Method, header: r.Header.Clone(), body: body}:
		default:
		}
	}))
	t.Cleanup(receiver.Close)

	input := fmt.Sprintf(`{"type":"demo.async","type_url":"type.googleapis.com/demo.EnrichInput","payload":"CgVoZWxsbw==","callback_url":%q}`, receiver.URL)
	response := httptest.NewRecorder()
	f.handler.ServeHTTP(response, httptest.NewRequest(http.MethodPost, "/v1/submit", strings.NewReader(input)).WithContext(ctx))
	if response.Code != http.StatusAccepted {
		t.Fatalf("submit returned HTTP %d: %s", response.Code, response.Body.String())
	}
	var accepted struct{ WorkflowID string }
	if err := json.NewDecoder(response.Body).Decode(&accepted); err != nil {
		t.Fatal(err)
	}
	if !f.hasSubmission(accepted.WorkflowID) {
		t.Fatalf("workflow %q was not registered by HTTP 202", accepted.WorkflowID)
	}
	if ok, err := f.cancel(ctx, accepted.WorkflowID); err != nil || !ok {
		t.Fatalf("cancel workflow: cancelled=%t, err=%v", ok, err)
	}
	f.start()

	for attempt := 1; attempt <= 2; attempt++ {
		select {
		case got := <-deliveries:
			if got.method != http.MethodPost || got.header.Get("Content-Type") != "application/x-protobuf" ||
				got.header.Get("X-Workflow-ID") != accepted.WorkflowID || got.header.Get("X-Workflow-Status") != string(api.WorkflowCancelled) {
				t.Fatalf("callback attempt %d: method=%q headers=%v", attempt, got.method, got.header)
			}
			var output anypb.Any
			if err := proto.Unmarshal(got.body, &output); err != nil || output.GetTypeUrl() != "" || len(output.GetValue()) != 0 {
				t.Fatalf("callback attempt %d: want empty result for cancellation, got %v, err=%v", attempt, &output, err)
			}
		case <-ctx.Done():
			t.Fatalf("waiting for callback attempt %d: %v", attempt, ctx.Err())
		}
	}
	eventually(t, func() bool { return !f.hasSubmission(accepted.WorkflowID) })
	if got := f.reads(); got != 2 {
		t.Fatalf("terminal workflow reads for two attempts = %d, want 2", got)
	}
}

func TestDirectWorkflowSubmissionDeliversCallback(t *testing.T) {
	f := newWorkflowNotificationFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	deliveries := make(chan string, 1)
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case deliveries <- r.Header.Get("X-Workflow-ID"):
		default:
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(receiver.Close)
	id, err := f.submit(ctx, receiver.URL)
	if err != nil || id == "" {
		t.Fatalf("direct submit: workflow ID %q, error %v", id, err)
	}
	if ok, err := f.cancel(ctx, id); err != nil || !ok {
		t.Fatalf("cancel workflow: cancelled=%t, err=%v", ok, err)
	}
	f.start()

	select {
	case got := <-deliveries:
		if got != id {
			t.Fatalf("callback workflow ID = %q, want %q", got, id)
		}
	case <-ctx.Done():
		t.Fatalf("directly submitted workflow %q did not receive a callback: %v", id, ctx.Err())
	}
	eventually(t, func() bool { return !f.hasSubmission(id) })
}

func TestWorkflowGRPCNotificationPreservesEnvelope(t *testing.T) {
	output := &anypb.Any{TypeUrl: "type.googleapis.com/demo.FormatOutput", Value: []byte("\x0a\x04done")}
	for _, tc := range []struct{ name, method, wantMethod string }{
		{name: "default", wantMethod: "/workflow.worker.Callback/Report"},
		{name: "override", method: "/demo.ResultReceiver/Receive", wantMethod: "/demo.ResultReceiver/Receive"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			receiver := grpc.NewServer(grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
				if method, _ := grpc.MethodFromServerStream(stream); method != tc.wantMethod {
					t.Errorf("callback method=%q, want %q", method, tc.wantMethod)
				}
				got := new(anypb.Any)
				if err := stream.RecvMsg(got); err != nil {
					return err
				}
				if !proto.Equal(got, output) {
					t.Errorf("callback output=%v, want %v", got, output)
				}
				return stream.SendMsg(&anypb.Any{})
			}))
			go receiver.Serve(listener)
			t.Cleanup(receiver.Stop)

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := sendGRPCWorkflowNotification(ctx, listener.Addr().String(), tc.method, output); err != nil {
				t.Fatal(err)
			}
		})
	}
}
