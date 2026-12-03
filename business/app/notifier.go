package app

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"workflowmvp/business/contract"
	workerpb "workflowmvp/gen/workflow/worker"
	"workflowmvp/workflow"
)

type Notifier struct {
	HTTP  *http.Client
	mu    sync.Mutex
	conns map[string]*grpc.ClientConn
}

func NewNotifier() *Notifier {
	return &Notifier{HTTP: http.DefaultClient, conns: map[string]*grpc.ClientConn{}}
}
func (n *Notifier) Send(ctx context.Context, callback contract.CallbackSpec, workflowID string, result workflow.Result) error {
	envelope := &anypb.Any{TypeUrl: result.Output.TypeURL, Value: result.Output.Data}
	switch callback.Kind {
	case contract.CallbackHTTP:
		body, err := proto.Marshal(envelope)
		if err != nil {
			return err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, callback.Target, bytes.NewReader(body))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/x-protobuf")
		req.Header.Set("X-Workflow-ID", workflowID)
		req.Header.Set("X-Workflow-Status", string(result.Status))
		resp, err := n.HTTP.Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		if resp.StatusCode/100 != 2 {
			return fmt.Errorf("callback http status %d", resp.StatusCode)
		}
		return nil
	case contract.CallbackGRPC:
		if !callback.Insecure {
			return fmt.Errorf("MVP callback grpc requires insecure=true")
		}
		var err error
		n.mu.Lock()
		conn := n.conns[callback.Target]
		if conn == nil {
			conn, err = grpc.NewClient(callback.Target, grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err == nil {
				n.conns[callback.Target] = conn
			}
		}
		n.mu.Unlock()
		if err != nil {
			return err
		}
		method := callback.Method
		if method == "" {
			method = workerpb.Callback_Report_FullMethodName
		}
		out := new(anypb.Any)
		return conn.Invoke(ctx, method, envelope, out)
	default:
		return fmt.Errorf("unsupported callback kind %q", callback.Kind)
	}
}
func (n *Notifier) Close() {
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, c := range n.conns {
		_ = c.Close()
	}
}
