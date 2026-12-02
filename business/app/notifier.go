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
)

type Notifier struct {
	HTTP  *http.Client
	mu    sync.Mutex
	conns map[string]*grpc.ClientConn
}

func NewNotifier() *Notifier {
	return &Notifier{HTTP: http.DefaultClient, conns: map[string]*grpc.ClientConn{}}
}
func (n *Notifier) Send(ctx context.Context, s contract.Submission, c contract.Completion) error {
	a := &anypb.Any{TypeUrl: c.Result.TypeURL, Value: c.Result.Data}
	b, err := proto.Marshal(a)
	if err != nil {
		return err
	}
	switch s.Callback.Kind {
	case contract.CallbackHTTP:
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.Callback.Target, bytes.NewReader(b))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/x-protobuf")
		req.Header.Set("X-Workflow-ID", c.WorkflowID)
		req.Header.Set("X-Workflow-Status", string(c.Status))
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
		if !s.Callback.Insecure {
			return fmt.Errorf("MVP callback grpc requires insecure=true")
		}
		n.mu.Lock()
		conn := n.conns[s.Callback.Target]
		if conn == nil {
			conn, err = grpc.NewClient(s.Callback.Target, grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err == nil {
				n.conns[s.Callback.Target] = conn
			}
		}
		n.mu.Unlock()
		if err != nil {
			return err
		}
		method := s.Callback.Method
		if method == "" {
			method = "/workflow.worker.Callback/Report"
		}
		out := new(anypb.Any)
		return conn.Invoke(ctx, method, a, out)
	default:
		return fmt.Errorf("unsupported callback kind %q", s.Callback.Kind)
	}
}
func (n *Notifier) Close() {
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, c := range n.conns {
		_ = c.Close()
	}
}
