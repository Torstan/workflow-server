package app

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
)

func TestCompletionWatcherReportsInvalidInterval(t *testing.T) {
	var logs bytes.Buffer
	watcher := &CompletionWatcher{Log: slog.New(slog.NewTextHandler(&logs, nil))}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	watcher.Run(ctx)

	if !strings.Contains(logs.String(), "level=ERROR") || !strings.Contains(logs.String(), "interval") {
		t.Fatalf("Run logged %q, want an interval configuration error", logs.String())
	}
}
