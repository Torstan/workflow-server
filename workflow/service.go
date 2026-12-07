package workflow

import (
	"context"
	"time"

	"workflow-server/workflow/scheduler"
)

// ErrWorkflowNotFound is returned by Get, GetResult, Detail, and Cancel for an unknown workflow ID.
var ErrWorkflowNotFound = scheduler.ErrWorkflowNotFound

// ErrInvalidWorkflow is returned by Create when the workflow definition or DAG is invalid.
var ErrInvalidWorkflow = scheduler.ErrInvalidWorkflow

type CreateRequest struct {
	Type                              string
	Version, Priority, MaxConcurrency int
	Timeout                           time.Duration
	Input, Fallback                   ProtoEnvelope
	ResultTaskKey                     string
	Tasks                             []TaskDefinition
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
	return x.s.Create(ctx, scheduler.CreateCommand{Type: r.Type, Version: r.Version, Priority: r.Priority, MaxConcurrency: r.MaxConcurrency, Timeout: r.Timeout, Input: r.Input, Fallback: r.Fallback, ResultTaskKey: r.ResultTaskKey, Tasks: r.Tasks})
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
	return Detail{
		Info:  Info{ID: d.Workflow.ID, Type: d.Workflow.Type, Version: d.Workflow.Version, Status: d.Workflow.Status, DeadlineAt: d.Workflow.DeadlineAt, ErrorMessage: d.Workflow.ErrorMessage},
		Steps: d.Steps,
	}, nil
}
