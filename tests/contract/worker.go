package contract

import (
	"context"
	"errors"
	"time"
)

var (
	ErrExecutionLost  = errors.New("execution no longer owns this step")
	ErrResultConflict = errors.New("a different result was already accepted")
)

type DependencyOutcome struct {
	Status       StepStatus
	Output       *ProtoEnvelope
	ErrorMessage string
}

type Assignment struct {
	WorkflowID, StepName, ExecutionID string
	WorkflowInput                     ProtoEnvelope
	Dependencies                      map[string]DependencyOutcome
	WorkflowRemaining                 time.Duration
}

// WorkerEndpoint exposes the worker protocol and the scheduler's instance view.
type WorkerEndpoint interface {
	Pull(ctx context.Context, instance, taskType string, version int32) (*Assignment, error)
	Heartbeat(ctx context.Context, instance string, active ...string) ([]string, error)
	Report(ctx context.Context, instance string, work Assignment, status StepStatus, output *ProtoEnvelope, message string) error
	WorkerStatus(ctx context.Context, instance string) (time.Time, bool, error)
}
