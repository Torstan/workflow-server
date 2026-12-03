// Package contract is the only workflow protocol package contract tests import.
// It intentionally exposes workflow/step semantics, not scheduler/task persistence details.
package contract

import "context"

type WorkflowStatus string

const (
	WorkflowSubmitted WorkflowStatus = "SUBMITTED"
	WorkflowRunning   WorkflowStatus = "RUNNING"
	WorkflowSucceeded WorkflowStatus = "SUCCEEDED"
	WorkflowFailed    WorkflowStatus = "FAILED"
	WorkflowCancelled WorkflowStatus = "CANCELLED"
)

type StepStatus string

const (
	StepBlocked   StepStatus = "BLOCKED"
	StepReady     StepStatus = "READY"
	StepRunning   StepStatus = "RUNNING"
	StepWaiting   StepStatus = "WAITING"
	StepSucceeded StepStatus = "SUCCEEDED"
	StepFailed    StepStatus = "FAILED"
	StepSkipped   StepStatus = "SKIPPED"
	StepCancelled StepStatus = "CANCELLED"
)

type ProtoEnvelope struct {
	TypeURL string
	Data    []byte
}
type StepInfo struct {
	Name                    string
	Status                  StepStatus
	Message                 string
	StateChangedAtUnixMicro int64
}
type WorkflowDetail struct {
	ID           string
	Status       WorkflowStatus
	Steps        []StepInfo
	ErrorMessage string
}
type WorkflowResult struct {
	Status       WorkflowStatus
	Output       ProtoEnvelope
	ErrorMessage string
}
type SubmitRequest struct {
	RequestID, RequestType string
	Payload                ProtoEnvelope
}
type SubmitResponse struct {
	WorkflowID string
	Status     WorkflowStatus
}

type Client interface {
	Submit(context.Context, SubmitRequest) (SubmitResponse, error)
	GetWorkflow(context.Context, string) (WorkflowDetail, error)
	GetResult(context.Context, string) (WorkflowResult, error)
	Cancel(context.Context, string) error
}
