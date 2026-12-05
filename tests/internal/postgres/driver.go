// Package postgres runs live PostgreSQL Scheduler instances for integration tests.
package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"workflowmvp/workflow"
	"workflowmvp/workflow/scheduler"
)

const schedulerCount = 2

type Driver struct {
	Schedulers [schedulerCount]*scheduler.Scheduler
	Workflow   workflow.Service
	cancel     context.CancelFunc
	stopped    chan error
}

// New starts two schedulers sharing the fixture-owned database.
func New(pool *pgxpool.Pool) *Driver {
	ctx, cancel := context.WithCancel(context.Background())
	d := &Driver{cancel: cancel, stopped: make(chan error, schedulerCount)}
	for i := range schedulerCount {
		s := scheduler.NewPostgres(pool)
		d.Schedulers[i] = s
		go func() {
			d.stopped <- s.Run(ctx, scheduler.RunConfig{
				PollInterval: 5 * time.Millisecond, ClaimBatch: 10,
			})
		}()
	}
	d.Workflow = workflow.NewService(d.Schedulers[0])
	return d
}

func (d *Driver) Close() error {
	d.cancel()
	var err error
	for range schedulerCount {
		err = errors.Join(err, <-d.stopped)
	}
	return err
}

func (d *Driver) Submit(ctx context.Context, kind string, payload workflow.ProtoEnvelope) (string, error) {
	def := workflow.CreateRequest{
		Type: kind, Version: 1, MaxConcurrency: 2, Timeout: time.Minute,
		Input:    payload,
		Fallback: workflow.ProtoEnvelope{TypeURL: "fallback", Data: []byte("fallback")},
	}
	switch kind {
	case "contract.chain":
		def.ResultTaskKey = "after"
		def.Tasks = []workflow.TaskDefinition{
			{Key: "remote", Type: "enrich", Version: 1},
			{Key: "after", Type: "format", Version: 1, DependsOn: []string{"remote"}},
		}
	case "contract.timeout", "contract.active-deadline":
		def.Timeout = 40 * time.Millisecond
		if kind == "contract.active-deadline" {
			def.Timeout = 4 * time.Second
		}
		def.ResultTaskKey = "slow"
		def.Tasks = []workflow.TaskDefinition{{Key: "slow", Type: "enrich", Version: 1}}
	case "contract.parallel", "contract.serial":
		def.MaxConcurrency = 3
		if kind == "contract.serial" {
			def.MaxConcurrency = 1
		}
		def.ResultTaskKey = "retry"
		def.Tasks = []workflow.TaskDefinition{
			{Key: "retry", Type: "retry", Version: 1, MaxAttempts: 2},
			{Key: "peer", Type: "peer", Version: 1, MaxAttempts: 1},
			{Key: "missing", Type: "missing", Version: 1, MaxAttempts: 1},
		}
	default:
		return "", fmt.Errorf("unsupported fixture request type %q", kind)
	}
	return d.Workflow.Create(ctx, def)
}

func (d *Driver) Detail(ctx context.Context, id string) (workflow.Detail, error) {
	detail, err := d.Workflow.Detail(ctx, id)
	if detail.Info.Status == workflow.Reporting {
		detail.Info.Status = workflow.Running
	}
	return detail, err
}

func (d *Driver) GetResult(ctx context.Context, id string) (workflow.Result, error) {
	r, err := d.Workflow.GetResult(ctx, id)
	if r.Status == workflow.Reporting {
		r.Status = workflow.Running
	}
	return r, err
}

func (d *Driver) Cancel(ctx context.Context, id string) error {
	_, err := d.Workflow.Cancel(ctx, id)
	return err
}
