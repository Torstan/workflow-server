// Package contract defines data contracts used by the business application.
// It must not depend on business or workflow implementation packages.
package contract

import "time"

type Status string

const (
	StatusPending   Status = "PENDING"
	StatusRunning   Status = "RUNNING"
	StatusReporting Status = "REPORTING"
	StatusSucceeded Status = "SUCCEEDED"
	StatusFailed    Status = "FAILED"
	StatusCancelled Status = "CANCELLED"
)

type ProtoEnvelope struct {
	TypeURL string
	Data    []byte
}
type Binding struct {
	Target string `json:"target"`
	Source string `json:"source"`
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
type CreateWorkflowRequest struct {
	Type                              string
	Version, Priority, MaxConcurrency int
	Timeout                           time.Duration
	Input, Fallback                   ProtoEnvelope
	ResultTaskKey                     string
	Tasks                             []TaskDefinition
}
type WorkflowInfo struct {
	ID, Type     string
	Version      int
	Status       Status
	DeadlineAt   time.Time
	ErrorMessage string
}
type WorkflowResult struct {
	Status       Status
	Output       ProtoEnvelope
	ErrorMessage string
}

type WorkflowService interface {
	Create(CreateContext, CreateWorkflowRequest) (string, error)
	Get(CreateContext, string) (WorkflowInfo, error)
	GetResult(CreateContext, string) (WorkflowResult, error)
	Cancel(CreateContext, string) (bool, error)
}

// Small context-compatible interface prevents this contract package from depending on implementation details.
type CreateContext interface {
	Done() <-chan struct{}
	Err() error
	Deadline() (time.Time, bool)
	Value(any) any
}

type Completion struct {
	WorkflowID   string
	Status       Status
	Result       ProtoEnvelope
	ErrorMessage string
}
type CompletionSink interface{ Publish(Completion) }
