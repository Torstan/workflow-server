package runtime

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"time"

	api "workflowmvp/tests/contract"
)

const failureWindow = 20 * time.Second

func (r *Runtime) WorkerStatus(_ context.Context, instance string) (time.Time, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	seen := r.lastSeen[instance]
	return seen, time.Since(seen) < failureWindow, nil
}

// Expired unconfirmed grants do not consume attempts. For confirmed work the
// instance's most recent contact governs all its running steps.
func (r *Runtime) maintain(now time.Time) {
	for _, w := range r.workflows {
		if w.status != api.WorkflowRunning {
			continue
		}
		if !now.Before(w.deadline) {
			w.close(api.WorkflowFailed, "workflow deadline exceeded", now)
			w.output = api.ProtoEnvelope{TypeURL: "fallback", Data: []byte("fallback")}
			continue
		}
		for _, s := range w.steps {
			var deadline time.Time
			switch s.Status {
			case api.StepWaiting:
				deadline = s.firstDeadline
			case api.StepRunning:
				deadline = r.lastSeen[s.owner].Add(failureWindow)
			default:
				continue
			}
			if !now.Before(deadline) {
				s.owner, s.execution, s.result = "", "", nil
				w.retryOrFail(s, "worker unavailable", now)
			}
		}
	}
}

func (w *workflow) retryOrFail(s *step, message string, now time.Time) {
	if s.attempts < s.limit {
		s.enter(api.StepReady, message, now)
		return
	}
	s.enter(api.StepFailed, message, now)
	w.close(api.WorkflowFailed, message, now)
}

func (r *Runtime) Pull(_ context.Context, instance, kind string, version int32) (*api.Assignment, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := time.Now()
	r.maintain(now)
	r.lastSeen[instance] = now
	for _, w := range r.workflows {
		if version != 1 || w.status != api.WorkflowRunning {
			continue
		}
		used := 0
		var candidate *step
		for _, s := range w.steps {
			if s.active() {
				used++
			}
			if s.Status == api.StepReady && s.kind == kind {
				candidate = s
			}
		}
		if candidate == nil || used >= w.capacity {
			continue
		}
		s := candidate
		r.nextExecution++
		s.owner, s.execution, s.result = instance, fmt.Sprintf("run-%d", r.nextExecution), nil
		s.firstDeadline = now.Add(failureWindow)
		s.enter(api.StepWaiting, "", now)
		var deps map[string]api.DependencyOutcome
		if s.Name == "after" {
			prev := w.steps[0]
			out := api.DependencyOutcome{Status: prev.Status, ErrorMessage: prev.Message}
			if prev.result != nil && prev.result.output != nil {
				out.Output = &api.ProtoEnvelope{TypeURL: prev.result.output.TypeURL, Data: bytes.Clone(prev.result.output.Data)}
			}
			deps = map[string]api.DependencyOutcome{prev.Name: out}
		}
		return &api.Assignment{
			WorkflowID: w.id, StepName: s.Name, ExecutionID: s.execution,
			WorkflowInput:     api.ProtoEnvelope{TypeURL: w.input.TypeURL, Data: bytes.Clone(w.input.Data)},
			Dependencies:      deps,
			WorkflowRemaining: w.deadline.Sub(now),
		}, nil
	}
	return nil, nil
}

func (r *Runtime) Heartbeat(_ context.Context, instance string, active ...string) ([]string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := time.Now()
	r.maintain(now)
	r.lastSeen[instance] = now
	owned := make(map[string]*step)
	for _, w := range r.workflows {
		for _, s := range w.steps {
			if s.owner == instance && s.active() {
				owned[s.execution] = s
			}
		}
	}
	var lost []string
	for _, id := range active {
		s := owned[id]
		if s == nil {
			lost = append(lost, id)
		} else if s.Status == api.StepWaiting {
			s.enter(api.StepRunning, "", now)
			s.attempts++
		}
	}
	return lost, nil
}

func (r *Runtime) Report(_ context.Context, instance string, work api.Assignment, status api.StepStatus, output *api.ProtoEnvelope, message string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := time.Now()
	r.maintain(now)
	w := r.workflows[work.WorkflowID]
	if w == nil {
		return api.ErrExecutionLost
	}
	idx := slices.IndexFunc(w.steps, func(s *step) bool {
		return s.Name == work.StepName && s.owner == instance && s.execution == work.ExecutionID
	})
	if idx < 0 {
		return api.ErrExecutionLost
	}
	s := w.steps[idx]
	if old := s.result; old != nil {
		if old.status != status || old.message != message || !sameOutput(old.output, output) {
			return api.ErrResultConflict
		}
		return nil
	}
	if !s.active() {
		return api.ErrExecutionLost
	}
	if s.Status == api.StepWaiting {
		s.attempts++
	}
	s.result = &receipt{status: status, message: message}
	if output != nil {
		s.result.output = &api.ProtoEnvelope{TypeURL: output.TypeURL, Data: bytes.Clone(output.Data)}
	}
	if status == api.StepFailed {
		w.retryOrFail(s, message, now)
		return nil
	}
	s.enter(api.StepSucceeded, "", now)
	if s.Name == "remote" {
		w.steps[1].enter(api.StepReady, "", now)
	}
	var final api.ProtoEnvelope
	for _, step := range w.steps {
		if step.Status != api.StepSucceeded {
			return nil
		}
		if step.Name == w.resultStep && step.result != nil && step.result.output != nil {
			final = *step.result.output
		}
	}
	w.status, w.output = api.WorkflowSucceeded, final
	return nil
}

func sameOutput(a, b *api.ProtoEnvelope) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.TypeURL == b.TypeURL && bytes.Equal(a.Data, b.Data)
}
