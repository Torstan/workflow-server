package main

import (
	"context"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"workflowmvp/cmd/internal/workertls"
	workerpb "workflowmvp/gen/workflow/worker"
)

func TestRunAppProcess(t *testing.T) {
	if os.Getenv("TEST_RUN_WORKFLOW_APP") == "1" {
		main()
	}
}

func TestWorkerListenerAndUnreachableDatabaseStartup(t *testing.T) {
	if _, _, err := prepareWorkerListener(":0", workertls.Files{}); err == nil || !strings.Contains(err.Error(), "non-loopback address requires mutual TLS") {
		t.Fatalf("prepareWorkerListener(:0) err = %v, want non-loopback mutual TLS rejection", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestRunAppProcess$")
	cmd.Env = append(os.Environ(),
		"TEST_RUN_WORKFLOW_APP=1", "DATABASE_URL=postgres://127.0.0.1:1/workflow_test",
		"HTTP_ADDR=127.0.0.1:0", "WORKER_GRPC_ADDR=127.0.0.1:0", "WORKFLOW_RETENTION=",
		"WORKER_GRPC_TLS_CERT=", "WORKER_GRPC_TLS_KEY=", "WORKER_GRPC_CLIENT_CA=",
	)
	out, err := cmd.CombinedOutput()
	if ctx.Err() != nil || err == nil || !strings.Contains(string(out), "database ping") {
		t.Fatalf("expected database ping failure, got ctx=%v err=%v:\n%s", ctx.Err(), err, out)
	}
}

func TestParsePoolConfigAndRetention(t *testing.T) {
	for _, tc := range []struct {
		name      string
		dsn       string
		minConns  int32
		exactConn int32
		wantParam map[string]string
		forbidKey string
	}{
		{
			"defaults", "postgres://postgres:postgres@127.0.0.1:5432/workflow_test", 16, 0,
			map[string]string{"statement_timeout": "30s", "lock_timeout": "5s", "idle_in_transaction_session_timeout": "30s"}, "",
		},
		{
			"url_overrides", "postgres://postgres:postgres@127.0.0.1:5432/workflow_test?pool_max_conns=6&statement_timeout=10s", 0, 6,
			map[string]string{"statement_timeout": "10s"}, "",
		},
		{
			"kv_case_insensitive", "host=127.0.0.1 port=5432 dbname=workflow_test pool_max_conns = 5 Lock_Timeout=2s", 0, 5,
			map[string]string{"Lock_Timeout": "2s"}, "lock_timeout",
		},
		{
			"quoted_password", "host=127.0.0.1 port=5432 dbname=workflow_test password='foo pool_max_conns=5'", 16, 0,
			nil, "",
		},
		{
			"url_uppercase_param", "postgres://postgres:postgres@127.0.0.1:5432/workflow_test?STATEMENT_TIMEOUT=10s", 16, 0,
			map[string]string{"STATEMENT_TIMEOUT": "10s"}, "statement_timeout",
		},
	} {
		cfg, err := parsePoolConfig(tc.dsn)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if (tc.minConns > 0 && cfg.MaxConns < tc.minConns) || (tc.exactConn > 0 && cfg.MaxConns != tc.exactConn) {
			t.Fatalf("%s: MaxConns=%d", tc.name, cfg.MaxConns)
		}
		for k, want := range tc.wantParam {
			if got := cfg.ConnConfig.RuntimeParams[k]; got != want {
				t.Fatalf("%s: %s=%q, want %q", tc.name, k, got, want)
			}
		}
		if tc.forbidKey != "" {
			if _, dup := cfg.ConnConfig.RuntimeParams[tc.forbidKey]; dup {
				t.Fatalf("%s: duplicate key %s in %v", tc.name, tc.forbidKey, cfg.ConnConfig.RuntimeParams)
			}
		}
	}

	for _, tc := range []struct {
		raw  string
		want time.Duration
		bad  bool
	}{
		{"", defaultWorkflowRetention, false},
		{"0", 0, false},
		{"24h", 24 * time.Hour, false},
		{"-1s", 0, true},
		{"bogus", 0, true},
	} {
		got, err := parseWorkflowRetention(tc.raw)
		if (err != nil) != tc.bad || (!tc.bad && got != tc.want) {
			t.Fatalf("parseWorkflowRetention(%q) = (%v, %v), want (%v, bad=%t)", tc.raw, got, err, tc.want, tc.bad)
		}
	}
}

type blockingWorkerServer struct {
	workerpb.UnimplementedWorkerSchedulerServer
	entered, release chan struct{}
}

func (b *blockingWorkerServer) Heartbeat(ctx context.Context, _ *workerpb.HeartbeatRequest) (*workerpb.HeartbeatResponse, error) {
	close(b.entered)
	select {
	case <-b.release:
		return &workerpb.HeartbeatResponse{}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestShutdownServersDrainsConcurrentlyAndEnforcesSingleTimeout(t *testing.T) {
	grpcLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	grpcSrv := grpc.NewServer()
	blocker := &blockingWorkerServer{entered: make(chan struct{}), release: make(chan struct{})}
	workerpb.RegisterWorkerSchedulerServer(grpcSrv, blocker)
	grpcDone := make(chan error, 1)
	go func() { grpcDone <- grpcSrv.Serve(grpcLis) }()
	t.Cleanup(func() { grpcSrv.Stop(); <-grpcDone })

	httpLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	httpSrv := newHTTPServer(httpLis.Addr().String(), http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }))
	httpDone := make(chan error, 1)
	go func() { httpDone <- httpSrv.Serve(httpLis) }()
	t.Cleanup(func() { _ = httpSrv.Close(); <-httpDone })

	conn, err := grpc.NewClient("passthrough:///"+grpcLis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	rpcDone := make(chan error, 1)
	go func() {
		_, err := workerpb.NewWorkerSchedulerClient(conn).Heartbeat(context.Background(), &workerpb.HeartbeatRequest{InstanceId: "w1"})
		rpcDone <- err
	}()
	<-blocker.entered

	shutdownDone := make(chan struct{})
	go func() { shutdownServers(400*time.Millisecond, grpcSrv, httpSrv); close(shutdownDone) }()

	// HTTP stops accepting requests while gRPC is still draining, then timeout force-stops gRPC.
	client := &http.Client{Timeout: 100 * time.Millisecond}
	stopped := false
	for deadline := time.Now().Add(250 * time.Millisecond); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if resp, err := client.Get("http://" + httpLis.Addr().String() + "/ping"); err != nil {
			stopped = true
			break
		} else {
			_ = resp.Body.Close()
		}
	}
	if !stopped {
		close(blocker.release)
		<-shutdownDone
		t.Fatal("HTTP kept accepting requests while gRPC GracefulStop was draining")
	}
	select {
	case <-shutdownDone:
		t.Fatal("shutdownServers finished before gRPC timeout while verifying concurrent HTTP stop")
	default:
	}
	select {
	case <-shutdownDone:
	case <-time.After(2 * time.Second):
		close(blocker.release)
		t.Fatal("shutdownServers did not enforce timeout on stuck gRPC server")
	}
	<-rpcDone
}
