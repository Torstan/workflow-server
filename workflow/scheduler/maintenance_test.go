package scheduler

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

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

func TestOnlyContextErrorAndMappings(t *testing.T) {
	running := context.Background()
	stopped, cancel := context.WithCancel(running)
	cancel()
	timedOut, cancelTimeout := context.WithDeadline(running, time.Now().Add(-time.Second))
	defer cancelTimeout()

	dbFailure := errors.New("connection refused")
	sockDeadline := fmt.Errorf("write tcp: %w", os.ErrDeadlineExceeded)

	for _, tc := range []struct {
		name   string
		ctx    context.Context
		err    error
		target error
		want   bool
	}{
		{"wrapped_cancel", stopped, fmt.Errorf("q: %w", context.Canceled), context.Canceled, true},
		{"joined_cancel_and_sock_deadline", stopped, errors.Join(context.Canceled, sockDeadline), context.Canceled, true},
		{"sock_deadline_on_canceled_ctx", stopped, sockDeadline, context.Canceled, true},
		{"sock_deadline_on_timed_out_ctx", timedOut, sockDeadline, context.DeadlineExceeded, true},
		{"sock_deadline_on_running_ctx_is_false", running, sockDeadline, context.Canceled, false},
		{"mismatched_deadline_vs_cancel", stopped, context.DeadlineExceeded, context.Canceled, false},
		{"joined_with_db_failure_is_false", stopped, errors.Join(sockDeadline, dbFailure), context.Canceled, false},
	} {
		if got := onlyContextError(tc.ctx, tc.err, tc.target); got != tc.want {
			t.Errorf("onlyContextError(%s) = %t, want %t", tc.name, got, tc.want)
		}
	}

	var logBuf bytes.Buffer
	log := slog.New(slog.NewTextHandler(&logBuf, nil))
	logMaintenanceError(log, stopped, "op", sockDeadline)
	if !strings.Contains(logBuf.String(), "level=INFO ") {
		t.Fatalf("shutdown maintenance error logged %q, want INFO", logBuf.String())
	}
	for _, err := range []error{context.Canceled, dbFailure} {
		logBuf.Reset()
		logMaintenanceError(log, running, "op", err)
		if !strings.Contains(logBuf.String(), "level=ERROR ") {
			t.Fatalf("running maintenance error(%v) logged %q, want ERROR", err, logBuf.String())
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
		{stopped, sockDeadline, codes.Canceled, false},
		{timedOut, sockDeadline, codes.DeadlineExceeded, false},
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

func TestRunStopsMaintenanceCycleOnCancel(t *testing.T) {
	schedPool, _ := newSchedulerTestPools(t, 1)

	// Hold the single connection so the first maintenance step blocks waiting for the pool.
	held, err := schedPool.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer held.Release()

	var logBuf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logBuf, nil)))
	defer slog.SetDefault(prev)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- NewPostgres(schedPool).Run(ctx, RunConfig{PollInterval: 5 * time.Millisecond, ClaimBatch: 10})
	}()

	time.Sleep(30 * time.Millisecond)
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run returned %v, want nil", err)
	}

	lines := 0
	for _, line := range strings.Split(strings.TrimSpace(logBuf.String()), "\n") {
		if line != "" {
			lines++
		}
	}
	if lines > 1 {
		t.Fatalf("maintenance logged %d canceled steps after ctx cancel (want <= 1):\n%s", lines, logBuf.String())
	}
}
