package workflow

import (
	"context"
	"errors"
	"time"
)

type Status string

const (
	Blocked   Status = "BLOCKED"
	Ready     Status = "READY"
	Running   Status = "RUNNING"
	Waiting   Status = "WAITING"
	Succeeded Status = "SUCCEEDED"
	Failed    Status = "FAILED"
	Cancelled Status = "CANCELLED"
)

type JoinPolicy string

const (
	JoinPolicyAllSucceeded JoinPolicy = "ALL_SUCCEEDED"
	JoinPolicyAllSettled   JoinPolicy = "ALL_SETTLED"
)

var (
	// ErrWorkflowNotFound is returned by Get, GetResult, Detail, and Cancel for an unknown workflow ID.
	ErrWorkflowNotFound = errors.New("workflow not found")
	// ErrInvalidWorkflow is returned by Create when the workflow definition or DAG is invalid.
	ErrInvalidWorkflow = errors.New("invalid workflow")
)

type ProtoEnvelope struct {
	TypeURL string
	Data    []byte
}

type TaskDefinition struct {
	Key         string     `json:"key"`
	Type        string     `json:"type"`
	Version     int        `json:"version"`
	DependsOn   []string   `json:"depends_on,omitempty"`
	JoinPolicy  JoinPolicy `json:"join_policy,omitempty"`
	Priority    int        `json:"priority,omitempty"`
	MaxAttempts int        `json:"max_attempts,omitempty"`
}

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

type Step struct {
	Name       string
	Status     Status
	Message    string
	Output     ProtoEnvelope
	DependsOn  []string
	JoinPolicy JoinPolicy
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
