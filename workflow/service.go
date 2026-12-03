package workflow

import (
	"context"
	"time"

	"workflowmvp/workflow/scheduler"
)

// ErrWorkflowNotFound is returned by Get and GetResult for an unknown workflow ID.
var ErrWorkflowNotFound = scheduler.ErrWorkflowNotFound

type CreateRequest struct {
	RequestID, Type                   string
	Version, Priority, MaxConcurrency int
	Timeout                           time.Duration
	Input, Fallback                   ProtoEnvelope
	ResultTaskKey                     string
	Tasks                             []TaskDefinition
}
type TaskDefinition struct {
	Key, Type             string
	Version               int
	InputTypeURL          string
	Bindings              []Binding
	DependsOn             []string
	Condition             string
	Priority, MaxAttempts int
}
type Info struct {
	ID, Type     string
	Version      int
	Status       Status
	DeadlineAt   time.Time
	ErrorMessage string
}
type Result struct {
	Status       Status
	Output       ProtoEnvelope
	ErrorMessage string
}
type Step struct {
	Name    string
	Status  Status
	Message string
	// StateChangedAtUnixMicro is when the step last entered its current status.
	StateChangedAtUnixMicro int64
}
type Detail struct {
	Info  Info
	Steps []Step
}
type Service interface {
	Create(context.Context, CreateRequest) (string, error)
	Get(context.Context, string) (Info, error)
	GetResult(context.Context, string) (Result, error)
	Cancel(context.Context, string) (bool, error)
	Detail(context.Context, string) (Detail, error)
}
type service struct{ s scheduler.API }

func NewService(s scheduler.API) Service { return &service{s: s} }
func (x *service) Create(ctx context.Context, r CreateRequest) (string, error) {
	ts := make([]scheduler.TaskDefinition, 0, len(r.Tasks))
	for _, t := range r.Tasks {
		ts = append(ts, scheduler.TaskDefinition{Key: t.Key, Type: t.Type, Version: t.Version, InputTypeURL: t.InputTypeURL, Bindings: t.Bindings, DependsOn: t.DependsOn, Condition: t.Condition, Priority: t.Priority, MaxAttempts: t.MaxAttempts})
	}
	return x.s.Create(ctx, scheduler.CreateCommand{Type: r.Type, Version: r.Version, Priority: r.Priority, MaxConcurrency: r.MaxConcurrency, Timeout: r.Timeout, Input: r.Input, Fallback: r.Fallback, ResultTaskKey: r.ResultTaskKey, Tasks: ts})
}
func (x *service) Get(ctx context.Context, id string) (Info, error) {
	w, e := x.s.Get(ctx, id)
	return Info{ID: w.ID, Type: w.Type, Version: w.Version, Status: w.Status, DeadlineAt: w.DeadlineAt, ErrorMessage: w.ErrorMessage}, e
}
func (x *service) GetResult(ctx context.Context, id string) (Result, error) {
	w, e := x.s.Get(ctx, id)
	return Result{Status: w.Status, Output: w.Result, ErrorMessage: w.ErrorMessage}, e
}
func (x *service) Cancel(ctx context.Context, id string) (bool, error) { return x.s.Cancel(ctx, id) }
func (x *service) Detail(ctx context.Context, id string) (Detail, error) {
	d, e := x.s.Detail(ctx, id)
	if e != nil {
		return Detail{}, e
	}
	o := Detail{Info: Info{ID: d.Workflow.ID, Type: d.Workflow.Type, Version: d.Workflow.Version, Status: d.Workflow.Status, DeadlineAt: d.Workflow.DeadlineAt, ErrorMessage: d.Workflow.ErrorMessage}}
	for _, s := range d.Steps {
		o.Steps = append(o.Steps, Step{Name: s.Name, Status: s.Status, Message: s.Message, StateChangedAtUnixMicro: s.StateChangedAtUnixMicro})
	}
	return o, nil
}
