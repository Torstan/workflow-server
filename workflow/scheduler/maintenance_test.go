package scheduler

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"workflowmvp/workflow/scheduler/internal/store"
)

func TestRunRejectsInvalidConfig(t *testing.T) {
	for _, cfg := range []RunConfig{
		{PollInterval: 0, ClaimBatch: 1},
		{PollInterval: time.Millisecond, ClaimBatch: 0},
		{PollInterval: time.Millisecond, ClaimBatch: -1},
	} {
		if err := (&Scheduler{}).Run(context.Background(), cfg); err == nil {
			t.Fatalf("Run accepted invalid config %+v", cfg)
		}
	}
}

// pgxMidWriteAbort produces a real pgx/v5 write-interruption error by blocking
// the socket write until ctx ends (canceled or deadline exceeded).
func pgxMidWriteAbort(t *testing.T, makeCtx func() (context.Context, context.CancelFunc)) (context.Context, error) {
	t.Helper()
	clientConn, serverConn := net.Pipe()
	done := make(chan struct{})
	defer func() { _ = serverConn.Close(); <-done }()

	go func() {
		defer close(done)
		var lenBuf [4]byte
		if _, err := serverConn.Read(lenBuf[:]); err != nil {
			return
		}
		if n := binary.BigEndian.Uint32(lenBuf[:]); n > 4 {
			_, _ = serverConn.Read(make([]byte, n-4))
		}
		// AuthenticationOk ('R') + ReadyForQuery ('Z'), then stop reading so the next Write blocks.
		_, _ = serverConn.Write([]byte{'R', 0, 0, 0, 8, 0, 0, 0, 0, 'Z', 0, 0, 0, 5, 'I'})
	}()

	cfg, err := pgx.ParseConfig("postgres://user@127.0.0.1:5432/db?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	cfg.DialFunc = func(context.Context, string, string) (net.Conn, error) { return clientConn, nil }
	conn, err := pgx.ConnectConfig(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := makeCtx()
	t.Cleanup(cancel)
	_, execErr := conn.Exec(ctx, "SELECT 1")
	_ = serverConn.Close()
	_ = conn.Close(context.Background())
	if execErr == nil {
		t.Fatal("expected pgx Exec to fail when context ends mid-write")
	}
	return ctx, execErr
}

func TestOnlyContextErrorAndMappings(t *testing.T) {
	running := context.Background()
	stopped, cancel := context.WithCancel(running)
	cancel()

	dbFailure := errors.New("connection refused")
	pgxCancelCtx, pgxCancelErr := pgxMidWriteAbort(t, func() (context.Context, context.CancelFunc) {
		ctx, c := context.WithCancel(context.Background())
		time.AfterFunc(15*time.Millisecond, c)
		return ctx, c
	})
	pgxDeadlineCtx, pgxDeadlineErr := pgxMidWriteAbort(t, func() (context.Context, context.CancelFunc) {
		return context.WithTimeout(context.Background(), 15*time.Millisecond)
	})

	for _, tc := range []struct {
		name   string
		ctx    context.Context
		err    error
		target error
		want   bool
	}{
		{"wrapped_cancel", stopped, fmt.Errorf("q: %w", context.Canceled), context.Canceled, true},
		{"joined_cancel_and_pgx_abort", stopped, errors.Join(context.Canceled, pgxCancelErr), context.Canceled, true},
		{"pgx_mid_write_cancel", pgxCancelCtx, pgxCancelErr, context.Canceled, true},
		{"pgx_mid_write_deadline", pgxDeadlineCtx, pgxDeadlineErr, context.DeadlineExceeded, true},
		{"running_ctx_pgx_abort_is_false", running, pgxCancelErr, context.Canceled, false},
		{"mismatched_deadline_vs_cancel", stopped, context.DeadlineExceeded, context.Canceled, false},
		{"joined_with_db_failure_is_false", stopped, errors.Join(pgxCancelErr, dbFailure), context.Canceled, false},
	} {
		if got := onlyContextError(tc.ctx, tc.err, tc.target); got != tc.want {
			t.Errorf("onlyContextError(%s) = %t, want %t", tc.name, got, tc.want)
		}
	}

	var logBuf bytes.Buffer
	log := slog.New(slog.NewTextHandler(&logBuf, nil))
	logMaintenanceError(log, pgxCancelCtx, "op", pgxCancelErr)
	if !strings.Contains(logBuf.String(), "level=INFO ") {
		t.Fatalf("shutdown maintenance error logged %q, want INFO", logBuf.String())
	}
	for _, tc := range []struct {
		name string
		ctx  context.Context
		err  error
	}{
		{"running_cancel", running, context.Canceled},
		{"db_failure", running, dbFailure},
	} {
		logBuf.Reset()
		logMaintenanceError(log, tc.ctx, "op", tc.err)
		if !strings.Contains(logBuf.String(), "level=ERROR ") {
			t.Fatalf("%s maintenance error logged %q, want ERROR", tc.name, logBuf.String())
		}
	}

	prev := slog.Default()
	defer slog.SetDefault(prev)
	for _, tc := range []struct {
		ctx       context.Context
		err       error
		wantCode  codes.Code
		wantError bool
	}{
		{running, store.ErrLeaseLost, codes.FailedPrecondition, false},
		{running, store.ErrResultConflict, codes.AlreadyExists, false},
		{pgxCancelCtx, pgxCancelErr, codes.Canceled, false},
		{pgxDeadlineCtx, pgxDeadlineErr, codes.DeadlineExceeded, false},
		{running, context.DeadlineExceeded, codes.DeadlineExceeded, false},
		{running, dbFailure, codes.Unavailable, true},
	} {
		logBuf.Reset()
		slog.SetDefault(slog.New(slog.NewTextHandler(&logBuf, nil)))
		got := workerRPCError(tc.ctx, tc.err)
		if code := status.Code(got); code != tc.wantCode || strings.Contains(logBuf.String(), "level=ERROR ") != tc.wantError {
			t.Errorf("workerRPCError(%v) = code %s / log %q, want %s / err=%t", tc.err, code, logBuf.String(), tc.wantCode, tc.wantError)
		}
	}
}
