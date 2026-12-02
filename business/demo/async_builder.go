package demo

import (
	"context"
	"fmt"
	"time"

	"workflowmvp/business/app"
	demopb "workflowmvp/gen/demo"
	"workflowmvp/workflow"
)

// AsyncBuilder defines the enrich and format steps for the demo.async request type.
type AsyncBuilder struct{}

func (AsyncBuilder) Build(_ context.Context, r app.Request) (workflow.CreateRequest, error) {
	m, err := workflow.NewMessage(workflow.ProtoEnvelope{TypeURL: r.Payload.TypeURL, Data: r.Payload.Data})
	if err != nil {
		return workflow.CreateRequest{}, err
	}
	if _, ok := m.(*demopb.EnrichInput); !ok {
		return workflow.CreateRequest{}, fmt.Errorf("demo.async wants demo.EnrichInput")
	}
	fallback, err := workflow.MarshalMessage(&demopb.WorkflowFallback{Code: "FAILED", Message: "async demo did not complete"})
	if err != nil {
		return workflow.CreateRequest{}, err
	}
	return workflow.CreateRequest{Type: "demo.async", Version: 1, MaxConcurrency: 1, Timeout: time.Minute,
		Input: workflow.ProtoEnvelope{TypeURL: r.Payload.TypeURL, Data: r.Payload.Data}, Fallback: fallback, ResultTaskKey: "format",
		Tasks: []workflow.TaskDefinition{
			{Key: "enrich", Type: "enrich", Version: 1, MaxAttempts: 3,
				InputTypeURL: "type.googleapis.com/demo.EnrichInput", Bindings: []workflow.Binding{{Target: "text", Source: "workflow.input.text"}, {Target: "suffix", Source: "workflow.input.suffix"}}},
			{Key: "format", Type: "format", Version: 1, MaxAttempts: 3, DependsOn: []string{"enrich"},
				InputTypeURL: "type.googleapis.com/demo.FormatInput", Bindings: []workflow.Binding{{Target: "text", Source: "tasks.enrich.output.text"}}},
		}}, nil
}
