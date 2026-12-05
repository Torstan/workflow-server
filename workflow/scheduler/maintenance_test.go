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

// pgxMidWriteAbort produces a real pgx/v5 write-interruption error by blocking
// the socket write until ctx ends (canceled or deadline exceeded).
func pgxMidWriteAbort(t *testing.T, makeCtx func() (context.Context, context.CancelFunc)) (context.Context, error) {
	t.Helper()
	clientConn, serverConn := net.Pipe()
	done := make(chan struct{})
	defer func() {
		_ = serverConn.Close()
		<-done
	}()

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
		t.Fatalf("parse pgx config: %v", err)
	}
	cfg.DialFunc = func(context.Context, string, string) (net.Conn, error) {
		return clientConn, nil
	}
	conn, err := pgx.ConnectConfig(context.Background(), cfg)
	if err != nil {
		t.Fatalf("connect fake pgx conn: %v", err)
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

func TestMaintenanceLogLevel(t *testing.T) {
	running := context.Background()
	stopped, cancel := context.WithCancel(running)
	cancel()
	timedOut, cancelTimeout := context.WithDeadline(running, time.Now().Add(-time.Second))
	defer cancelTimeout()

	canceledQuery := fmt.Errorf("query: %w", context.Canceled)
	dbFailure := errors.New("connection refused")
	pgxCancelCtx, pgxWriteAbort := pgxMidWriteAbort(t, func() (context.Context, context.CancelFunc) {
		ctx, c := context.WithCancel(context.Background())
		time.AfterFunc(15*time.Millisecond, c)
		return ctx, c
	})

	for _, tc := range []struct {
		name string
		ctx  context.Context
		err  error
		want slog.Level
	}{
		{"shutdown", stopped, canceledQuery, slog.LevelInfo},
		{"all attempts canceled", stopped, errors.Join(context.Canceled, canceledQuery), slog.LevelInfo},
		{"shutdown real pgx mid-write cancel", pgxCancelCtx, pgxWriteAbort, slog.LevelInfo},
		{"shutdown joined cancel and mid-write deadline", stopped, errors.Join(canceledQuery, pgxWriteAbort), slog.LevelInfo},
		{"scheduler running", running, context.Canceled, slog.LevelError},
		{"scheduler running socket deadline", running, pgxWriteAbort, slog.LevelError},
		{"context timed out with socket deadline", timedOut, pgxWriteAbort, slog.LevelError},
		{"query timed out", stopped, context.DeadlineExceeded, slog.LevelError},
		{"database failure during shutdown", stopped, fmt.Errorf("connect: %w", errors.Join(canceledQuery, dbFailure)), slog.LevelError},
		{"database failure joined with mid-write deadline", stopped, errors.Join(pgxWriteAbort, dbFailure), slog.LevelError},
	} {
		var output bytes.Buffer
		log := slog.New(slog.NewTextHandler(&output, nil))
		logMaintenanceError(log, tc.ctx, "claim reports", tc.err)
		if !strings.Contains(output.String(), "level="+tc.want.String()+" ") {
			t.Errorf("%s: want level %s, got %s", tc.name, tc.want, output.String())
		}
	}
}

func TestWorkerRPCError(t *testing.T) {
	running := context.Background()
	stopped, cancel := context.WithCancel(running)
	cancel()
	timedOut, cancelTimeout := context.WithDeadline(running, time.Now().Add(-time.Second))
	defer cancelTimeout()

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
		name      string
		ctx       context.Context
		err       error
		wantCode  codes.Code
		wantError bool
	}{
		{"lease lost", running, store.ErrLeaseLost, codes.FailedPrecondition, false},
		{"result conflict", running, store.ErrResultConflict, codes.AlreadyExists, false},
		{"context canceled", stopped, fmt.Errorf("query: %w", context.Canceled), codes.Canceled, false},
		{"context deadline exceeded", timedOut, fmt.Errorf("query: %w", context.DeadlineExceeded), codes.DeadlineExceeded, false},
		{"real pgx mid-write cancel", pgxCancelCtx, pgxCancelErr, codes.Canceled, false},
		{"real pgx mid-write deadline exceeded", pgxDeadlineCtx, pgxDeadlineErr, codes.DeadlineExceeded, false},
		{"joined cancel and mid-write deadline", stopped, errors.Join(context.Canceled, pgxCancelErr), codes.Canceled, false},
		{"running ctx query deadline exceeded", running, context.DeadlineExceeded, codes.DeadlineExceeded, false},
		{"canceled ctx independent query deadline exceeded", stopped, context.DeadlineExceeded, codes.DeadlineExceeded, false},
		{"running ctx socket write deadline is storage error", running, pgxCancelErr, codes.Unavailable, true},
		{"database failure", running, dbFailure, codes.Unavailable, true},
		{"canceled ctx joined with database failure", stopped, errors.Join(context.Canceled, dbFailure), codes.Unavailable, true},
		{"mid-write deadline joined with database failure", stopped, errors.Join(pgxCancelErr, dbFailure), codes.Unavailable, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var logBuf bytes.Buffer
			prev := slog.Default()
			slog.SetDefault(slog.New(slog.NewTextHandler(&logBuf, nil)))
			defer slog.SetDefault(prev)

			got := workerRPCError(tc.ctx, tc.err)
			if code := status.Code(got); code != tc.wantCode {
				t.Errorf("code = %s, want %s (err=%v)", code, tc.wantCode, got)
			}
			loggedErr := strings.Contains(logBuf.String(), "level=ERROR ")
			if loggedErr != tc.wantError {
				t.Errorf("logged ERROR = %v, want %v (log=%q)", loggedErr, tc.wantError, logBuf.String())
			}
		})
	}
}
