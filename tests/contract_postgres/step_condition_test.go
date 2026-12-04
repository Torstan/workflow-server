package contract_test

import (
	"bytes"
	"context"
	"testing"
	"time"

	api "workflowmvp/tests/contract"
)

func TestStepConditionReadsOnlyReferencedOutputs(t *testing.T) {
	const comparison = `${tasks.first.output.text} == "ready"`
	const bindingSource = "tasks.first.output.text"
	const inputType = "type.googleapis.com/google.protobuf.StringValue"
	output := &api.ProtoEnvelope{TypeURL: "type.googleapis.com/demo.EnrichOutput", Data: []byte("\x0a\x05ready")}
	for _, tc := range []struct {
		name          string
		condition     string
		bindingSource string
		output        *api.ProtoEnvelope
		workflow      api.WorkflowStatus
		step          api.StepStatus
	}{
		{"quoted_reference", `"${tasks.first.output.text}" == "${tasks.first.output.text}"`, "", nil, api.WorkflowRunning, api.StepReady},
		{"missing_output", comparison, "", nil, api.WorkflowFailed, api.StepFailed},
		{"referenced_output", comparison, "", output, api.WorkflowRunning, api.StepReady},
		{"false_skips_binding", "false", bindingSource, nil, api.WorkflowSucceeded, api.StepSkipped},
		{"true_requires_binding_output", "true", bindingSource, nil, api.WorkflowFailed, api.StepFailed},
		{"true_binds_output", "true", bindingSource, output, api.WorkflowRunning, api.StepReady},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			c, worker, id := conditionWorkflow(t, ctx, tc.condition, tc.bindingSource)
			first := pull(t, ctx, worker, "A", "prepare")
			if err := worker.Report(ctx, "A", first, api.StepSucceeded, tc.output, ""); err != nil {
				t.Fatal(err)
			}
			eventually(t, func() bool {
				detail, err := c.GetWorkflow(ctx, id)
				if err != nil {
					t.Fatal(err)
				}
				for _, step := range detail.Steps {
					if step.Name == "second" {
						return step.Status != api.StepBlocked && (tc.workflow == api.WorkflowRunning || detail.Status != api.WorkflowRunning)
					}
				}
				return false
			})
			assertSteps(t, ctx, c, id, tc.workflow, map[string]api.StepStatus{
				"first": api.StepSucceeded, "second": tc.step,
			})
			if tc.step == api.StepReady {
				second := pull(t, ctx, worker, "B", "publish")
				if second.WorkflowID != id || second.StepName != "second" {
					t.Fatalf("assignment = %+v, want workflow %s step second", second, id)
				}
				if tc.bindingSource != "" && (second.Input.TypeURL != inputType || !bytes.Equal(second.Input.Data, []byte("\x0a\x05ready"))) {
					t.Fatalf("downstream input = %+v, want StringValue(ready)", second.Input)
				}
			}
		})
	}
}
