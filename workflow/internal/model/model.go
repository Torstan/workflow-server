// +gobra

package model

import "time"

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

type ProtoEnvelope struct {
	TypeURL string
	Data    []byte
}

type Workflow struct {
	ID, Type, ResultTaskKey  string
	Version                  int
	Priority, MaxConcurrency int
	Status                   Status
	Input, Result, Fallback  ProtoEnvelope
	DeadlineAt               time.Time
	ErrorMessage             string
}

type TaskDefinition struct {
	Key, Type             string
	Version               int
	DependsOn             []string
	JoinPolicy            JoinPolicy
	Priority, MaxAttempts int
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
