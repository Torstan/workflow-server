package main

import (
	"strings"
	"testing"
	"time"

	"workflow-server/cmd/internal/workertls"
)

func TestWorkerListenerAndRetentionValidation(t *testing.T) {
	if _, _, err := prepareWorkerListener(":0", workertls.Files{}); err == nil || !strings.Contains(err.Error(), "non-loopback address requires mutual TLS") {
		t.Fatalf("prepareWorkerListener(:0) err = %v, want non-loopback mutual TLS rejection", err)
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
