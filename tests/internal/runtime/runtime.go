// Package runtime provides the independent in-memory workflow contract fixture.
package runtime

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	api "workflowmvp/tests/contract"
)

type workflow struct {
	detail   api.WorkflowDetail
	output   api.ProtoEnvelope
	deadline time.Time
}

func (w *workflow) cancelSteps(status api.WorkflowStatus, reason string) {
	w.detail.Status, w.detail.ErrorMessage = status, reason
	for i := range w.detail.Steps {
		step := &w.detail.Steps[i]
		if step.Status == api.StepReady || step.Status == api.StepBlocked {
			step.Status, step.Message = api.StepCancelled, reason
		}
	}
}

type Runtime struct {
	mu        sync.Mutex
	workflows map[string]*workflow
}

func New() *Runtime { return &Runtime{workflows: make(map[string]*workflow)} }

func (r *Runtime) Submit(_ context.Context, q api.SubmitRequest) (api.SubmitResponse, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	id := fmt.Sprintf("wf-%d", len(r.workflows)+1)
	w := &workflow{detail: api.WorkflowDetail{ID: id, Status: api.WorkflowRunning}, deadline: time.Now().Add(time.Minute)}
	switch q.RequestType {
	case "contract.chain":
		w.detail.Steps = []api.StepInfo{{Name: "remote", Status: api.StepReady}, {Name: "after", Status: api.StepBlocked}}
	case "contract.skipped":
		w.detail.Steps = []api.StepInfo{{Name: "remote", Status: api.StepSkipped}, {Name: "after", Status: api.StepSkipped}}
		w.detail.Status = api.WorkflowSucceeded
	case "contract.timeout":
		w.detail.Steps = []api.StepInfo{{Name: "slow", Status: api.StepReady}}
		w.deadline = time.Now().Add(40 * time.Millisecond)
	default:
		return api.SubmitResponse{}, fmt.Errorf("unsupported fixture request type %q", q.RequestType)
	}
	r.workflows[id] = w
	return api.SubmitResponse{WorkflowID: id, Status: api.WorkflowSubmitted}, nil
}

// Callers hold mu.
func (r *Runtime) lookup(id string) (*workflow, error) {
	w := r.workflows[id]
	if w == nil {
		return nil, errors.New("workflow not found")
	}
	return w, nil
}

// Reads simulate scheduler maintenance. Cancel acts on the current status.
func (w *workflow) expireIfDue() {
	if w.detail.Status == api.WorkflowRunning && !time.Now().Before(w.deadline) {
		w.cancelSteps(api.WorkflowFailed, "workflow deadline exceeded")
		w.output = api.ProtoEnvelope{TypeURL: "fallback", Data: []byte("fallback")}
	}
}

func (r *Runtime) GetWorkflow(_ context.Context, id string) (api.WorkflowDetail, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	w, err := r.lookup(id)
	if err != nil {
		return api.WorkflowDetail{}, err
	}
	w.expireIfDue()
	detail := w.detail
	detail.Steps = slices.Clone(detail.Steps)
	return detail, nil
}

func (r *Runtime) GetResult(_ context.Context, id string) (api.WorkflowResult, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	w, err := r.lookup(id)
	if err != nil {
		return api.WorkflowResult{}, err
	}
	w.expireIfDue()
	output := w.output
	output.Data = bytes.Clone(output.Data)
	return api.WorkflowResult{Status: w.detail.Status, Output: output, ErrorMessage: w.detail.ErrorMessage}, nil
}

func (r *Runtime) Cancel(_ context.Context, id string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	w, err := r.lookup(id)
	if err != nil {
		return err
	}
	if w.detail.Status == api.WorkflowRunning {
		w.cancelSteps(api.WorkflowCancelled, "workflow cancelled")
	}
	return nil
}
