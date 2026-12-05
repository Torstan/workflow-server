package app

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	workerpb "workflowmvp/gen/workflow/worker"
	"workflowmvp/workflow"
)

const (
	maxNotifierGRPCConns = 64
	maxHTTPBodyDrain     = 4096
)

// HTTPStatusError reports a non-2xx HTTP callback response status code.
type HTTPStatusError struct {
	StatusCode int
}

func (e *HTTPStatusError) Error() string {
	return fmt.Sprintf("callback http status %d", e.StatusCode)
}

type grpcConnEntry struct {
	conn     *grpc.ClientConn
	inFlight int
	lastUsed uint64
	evicted  bool
}

type Notifier struct {
	HTTP   *http.Client
	mu     sync.Mutex
	closed bool
	seq    uint64
	conns  map[string]*grpcConnEntry
}

func NewNotifier() *Notifier {
	return &Notifier{HTTP: http.DefaultClient, conns: map[string]*grpcConnEntry{}}
}

func (n *Notifier) Send(ctx context.Context, callback CallbackSpec, workflowID string, result workflow.Result) error {
	envelope := &anypb.Any{TypeUrl: result.Output.TypeURL, Value: result.Output.Data}
	switch callback.Kind {
	case CallbackHTTP:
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
		client := n.HTTP
		if client == nil {
			client = http.DefaultClient
		}
		resp, err := client.Do(req)
		if err != nil {
			return err
		}
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxHTTPBodyDrain))
		_ = resp.Body.Close()
		if resp.StatusCode/100 != 2 {
			return &HTTPStatusError{StatusCode: resp.StatusCode}
		}
		return nil
	case CallbackGRPC:
		if !callback.Insecure {
			return fmt.Errorf("MVP callback grpc requires insecure=true")
		}
		entry, err := n.acquireGRPCConn(callback.Target)
		if err != nil {
			return err
		}
		defer n.releaseGRPCConn(entry)
		method := callback.Method
		if method == "" {
			method = workerpb.Callback_Report_FullMethodName
		}
		out := new(anypb.Any)
		return entry.conn.Invoke(ctx, method, envelope, out)
	default:
		return fmt.Errorf("unsupported callback kind %q", callback.Kind)
	}
}

func (n *Notifier) acquireGRPCConn(target string) (*grpcConnEntry, error) {
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		return nil, errors.New("notifier is closed")
	}
	if entry := n.conns[target]; entry != nil {
		n.seq++
		entry.lastUsed = n.seq
		entry.inFlight++
		n.mu.Unlock()
		return entry, nil
	}
	created, err := grpc.NewClient(target, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		n.mu.Unlock()
		return nil, err
	}
	var victim *grpc.ClientConn
	if len(n.conns) >= maxNotifierGRPCConns {
		victim = n.evictIdleLRUConnLocked()
		if victim == nil {
			n.mu.Unlock()
			return &grpcConnEntry{conn: created, inFlight: 1, evicted: true}, nil
		}
	}
	if n.conns == nil {
		n.conns = map[string]*grpcConnEntry{}
	}
	n.seq++
	entry := &grpcConnEntry{conn: created, inFlight: 1, lastUsed: n.seq}
	n.conns[target] = entry
	n.mu.Unlock()

	if victim != nil {
		_ = victim.Close()
	}
	return entry, nil
}

func (n *Notifier) evictIdleLRUConnLocked() *grpc.ClientConn {
	var oldestKey string
	var oldest *grpcConnEntry
	for k, e := range n.conns {
		if e.inFlight == 0 && (oldest == nil || e.lastUsed < oldest.lastUsed) {
			oldestKey = k
			oldest = e
		}
	}
	if oldest == nil {
		return nil
	}
	delete(n.conns, oldestKey)
	oldest.evicted = true
	return oldest.conn
}

func (n *Notifier) releaseGRPCConn(entry *grpcConnEntry) {
	var toClose *grpc.ClientConn
	n.mu.Lock()
	entry.inFlight--
	if entry.inFlight == 0 && entry.evicted {
		toClose = entry.conn
	}
	n.mu.Unlock()
	if toClose != nil {
		_ = toClose.Close()
	}
}

func (n *Notifier) Close() {
	var toClose []*grpc.ClientConn
	n.mu.Lock()
	n.closed = true
	for k, e := range n.conns {
		e.evicted = true
		if e.inFlight == 0 {
			toClose = append(toClose, e.conn)
		}
		delete(n.conns, k)
	}
	n.mu.Unlock()
	for _, c := range toClose {
		_ = c.Close()
	}
}
