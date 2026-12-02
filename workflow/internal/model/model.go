package model

import "time"

type Status string

const (
	Pending   Status = "PENDING"
	Blocked   Status = "BLOCKED"
	Ready     Status = "READY"
	Running   Status = "RUNNING"
	Waiting   Status = "WAITING"
	Reporting Status = "REPORTING"
	Succeeded Status = "SUCCEEDED"
	Failed    Status = "FAILED"
	Cancelled Status = "CANCELLED"
	Skipped   Status = "SKIPPED"
)

type ProtoEnvelope struct {
	TypeURL string
	Data    []byte
}

type Binding struct {
	Target string `json:"target"`
	Source string `json:"source"`
}

type Workflow struct {
	ID, Type, ResultTaskKey  string
	Version                  int
	Priority, MaxConcurrency int
	RunningTasks             int
	Status                   Status
	Input, Result, Fallback  ProtoEnvelope
	DeadlineAt               time.Time
	ErrorMessage             string
	ReportAttempt            int
}
