package workflow

import "workflowmvp/workflow/internal/model"

// These types describe workflow definitions and results at the public API.
// Aliases preserve type identity at the scheduler boundary.
type Status = model.Status
type JoinPolicy = model.JoinPolicy
type ProtoEnvelope = model.ProtoEnvelope
type TaskDefinition = model.TaskDefinition
type Step = model.Step

const (
	Blocked   = model.Blocked
	Ready     = model.Ready
	Running   = model.Running
	Waiting   = model.Waiting
	Reporting = model.Reporting
	Succeeded = model.Succeeded
	Failed    = model.Failed
	Cancelled = model.Cancelled
)

const (
	JoinPolicyAllSucceeded = model.JoinPolicyAllSucceeded
	JoinPolicyAllSettled   = model.JoinPolicyAllSettled
)
