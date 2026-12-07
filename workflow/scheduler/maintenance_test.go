package scheduler

import (
	"context"
	"testing"
	"time"
)

func TestRunRejectsInvalidConfig(t *testing.T) {
	for _, cfg := range []RunConfig{
		{PollInterval: 0},
		{PollInterval: -time.Millisecond},
		{PollInterval: time.Second, WorkflowRetention: -time.Second},
	} {
		if err := (&Scheduler{}).Run(context.Background(), cfg); err == nil {
			t.Fatalf("Run accepted invalid config %+v", cfg)
		}
	}
}
