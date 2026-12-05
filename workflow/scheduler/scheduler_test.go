package scheduler

import (
	"context"
	"math"
	"testing"
	"time"

	"workflowmvp/workflow/internal/model"
)

func TestCreateRejectsOutOfInt32BoundsBeforeStore(t *testing.T) {
	if math.MaxInt <= math.MaxInt32 {
		t.Skip("64-bit int required to construct values outside int32 range")
	}
	overInt32 := int(int64(math.MaxInt32) + 1)
	underInt32 := int(int64(math.MinInt32) - 1)

	base := func() CreateCommand {
		return CreateCommand{
			Type:           "demo",
			Version:        1,
			Priority:       0,
			MaxConcurrency: 1,
			Timeout:        time.Second,
			Tasks: []TaskDefinition{{
				Key:         "step-a",
				Type:        "work",
				Version:     1,
				JoinPolicy:  model.JoinPolicyAllSucceeded,
				Priority:    0,
				MaxAttempts: 3,
			}},
		}
	}

	cases := []struct {
		name   string
		mutate func(*CreateCommand)
	}{
		{"workflow_version_above_int32", func(c *CreateCommand) { c.Version = overInt32 }},
		{"workflow_version_below_int32", func(c *CreateCommand) { c.Version = underInt32 }},
		{"workflow_priority_above_int32", func(c *CreateCommand) { c.Priority = overInt32 }},
		{"workflow_priority_below_int32", func(c *CreateCommand) { c.Priority = underInt32 }},
		{"max_concurrency_above_int32", func(c *CreateCommand) { c.MaxConcurrency = overInt32 }},
		{"task_priority_above_int32", func(c *CreateCommand) { c.Tasks[0].Priority = overInt32 }},
		{"task_priority_below_int32", func(c *CreateCommand) { c.Tasks[0].Priority = underInt32 }},
		{"task_max_attempts_above_int32", func(c *CreateCommand) { c.Tasks[0].MaxAttempts = overInt32 }},
	}

	s := &Scheduler{} // nil repo: validation must reject before touching PostgreSQL.
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cmd := base()
			tc.mutate(&cmd)
			var err error
			var panicked any
			func() {
				defer func() { panicked = recover() }()
				_, err = s.Create(context.Background(), cmd)
			}()
			if panicked != nil {
				t.Fatalf("Create reached store (panicked: %v) instead of rejecting out-of-int32 input", panicked)
			}
			if err == nil {
				t.Fatal("Create accepted out-of-int32 input, want validation error")
			}
		})
	}
}
