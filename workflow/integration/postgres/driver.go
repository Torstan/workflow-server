// Package postgres connects the independent workflow contract to PostgreSQL.
package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	_ "google.golang.org/protobuf/types/known/wrapperspb" // Register the fixture's input type.
	api "workflowmvp/tests/contract"
	"workflowmvp/workflow"
	"workflowmvp/workflow/scheduler"
)

const schedulerCount = 2

type Driver struct {
	Schedulers [schedulerCount]*scheduler.Scheduler
	wf         workflow.Service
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
				Owner: fmt.Sprintf("contract-pg-%d", i), PollInterval: 5 * time.Millisecond,
				LeaseDuration: time.Second, ClaimBatch: 10, ReportRetry: time.Second,
			})
		}()
	}
	d.wf = workflow.NewService(d.Schedulers[0])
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

func (d *Driver) Submit(ctx context.Context, q api.SubmitRequest) (api.SubmitResponse, error) {
	const stringType = "type.googleapis.com/google.protobuf.StringValue"
	def := workflow.CreateRequest{
		RequestID: q.RequestID, Type: q.RequestType, Version: 1, MaxConcurrency: 2, Timeout: time.Minute,
		Input:    workflow.ProtoEnvelope{TypeURL: q.Payload.TypeURL, Data: q.Payload.Data},
		Fallback: workflow.ProtoEnvelope{TypeURL: "fallback", Data: []byte("fallback")},
	}
	switch q.RequestType {
	case "contract.chain", "contract.skipped":
		def.ResultTaskKey = "after"
		def.Tasks = []workflow.TaskDefinition{
			{Key: "remote", Type: "enrich", Version: 1, InputTypeURL: stringType},
			{Key: "after", Type: "format", Version: 1, InputTypeURL: stringType, DependsOn: []string{"remote"}},
		}
		if q.RequestType == "contract.skipped" {
			for i := range def.Tasks {
				def.Tasks[i].Condition = "false"
			}
		}
	case "contract.timeout", "contract.active-deadline":
		def.Timeout = 40 * time.Millisecond
		if q.RequestType == "contract.active-deadline" {
			def.Timeout = 4 * time.Second
		}
		def.ResultTaskKey = "slow"
		def.Tasks = []workflow.TaskDefinition{{Key: "slow", Type: "enrich", Version: 1, InputTypeURL: stringType}}
	case "contract.parallel", "contract.serial":
		def.MaxConcurrency = 3
		if q.RequestType == "contract.serial" {
			def.MaxConcurrency = 1
		}
		def.ResultTaskKey = "retry"
		def.Tasks = []workflow.TaskDefinition{
			{Key: "retry", Type: "retry", Version: 1, InputTypeURL: stringType, MaxAttempts: 2},
			{Key: "peer", Type: "peer", Version: 1, InputTypeURL: stringType, MaxAttempts: 1},
			{Key: "missing", Type: "missing", Version: 1, InputTypeURL: stringType, MaxAttempts: 1},
		}
	default:
		return api.SubmitResponse{}, fmt.Errorf("unsupported fixture request type %q", q.RequestType)
	}
	id, err := d.wf.Create(ctx, def)
	if err != nil {
		return api.SubmitResponse{}, err
	}
	return api.SubmitResponse{WorkflowID: id, Status: api.WorkflowSubmitted}, nil
}

func (d *Driver) GetWorkflow(ctx context.Context, id string) (api.WorkflowDetail, error) {
	detail, err := d.wf.Detail(ctx, id)
	if err != nil {
		return api.WorkflowDetail{}, err
	}
	out := api.WorkflowDetail{ID: detail.Info.ID, Status: status(detail.Info.Status), ErrorMessage: detail.Info.ErrorMessage}
	for _, step := range detail.Steps {
		out.Steps = append(out.Steps, api.StepInfo{
			Name: step.Name, Status: api.StepStatus(step.Status), Message: step.Message, StateChangedAtUnixMicro: step.StateChangedAtUnixMicro,
		})
	}
	return out, nil
}

func (d *Driver) GetResult(ctx context.Context, id string) (api.WorkflowResult, error) {
	r, err := d.wf.GetResult(ctx, id)
	return api.WorkflowResult{Status: status(r.Status), Output: api.ProtoEnvelope{TypeURL: r.Output.TypeURL, Data: r.Output.Data}, ErrorMessage: r.ErrorMessage}, err
}

func (d *Driver) Cancel(ctx context.Context, id string) error {
	_, err := d.wf.Cancel(ctx, id)
	return err
}

func status(s workflow.Status) api.WorkflowStatus {
	if s == workflow.Pending || s == workflow.Reporting {
		return api.WorkflowRunning
	}
	return api.WorkflowStatus(s)
}
