package scheduler

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
)

func TestRunRejectsInvalidPollInterval(t *testing.T) {
	if err := (&Scheduler{}).Run(context.Background(), RunConfig{ClaimBatch: 1}); err == nil {
		t.Fatal("Run accepted a zero poll interval")
	}
}

func TestRunRejectsInvalidClaimBatch(t *testing.T) {
	for _, batch := range []int{0, -1} {
		if err := (&Scheduler{}).Run(context.Background(), RunConfig{PollInterval: 1, ClaimBatch: batch}); err == nil {
			t.Fatalf("Run accepted claim batch %d", batch)
		}
	}
}

func TestMaintenanceLogLevel(t *testing.T) {
	running := context.Background()
	stopped, cancel := context.WithCancel(running)
	cancel()
	canceledQuery := fmt.Errorf("query: %w", context.Canceled)
	dbFailure := errors.New("connection refused")

	for _, tc := range []struct {
		name string
		ctx  context.Context
		err  error
		want slog.Level
	}{
		{"shutdown", stopped, canceledQuery, slog.LevelInfo},
		{"all attempts canceled", stopped, errors.Join(context.Canceled, canceledQuery), slog.LevelInfo},
		{"scheduler running", running, context.Canceled, slog.LevelError},
		{"query timed out", stopped, context.DeadlineExceeded, slog.LevelError},
		{"database failure during shutdown", stopped, fmt.Errorf("connect: %w", errors.Join(canceledQuery, dbFailure)), slog.LevelError},
	} {
		var output bytes.Buffer
		log := slog.New(slog.NewTextHandler(&output, nil))
		logMaintenanceError(log, tc.ctx, "claim reports", tc.err)
		if !strings.Contains(output.String(), "level="+tc.want.String()+" ") {
			t.Errorf("%s: want level %s, got %s", tc.name, tc.want, output.String())
		}
	}
}
