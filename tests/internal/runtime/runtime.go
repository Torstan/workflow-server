// Package runtime provides the independent in-memory workflow contract fixture.
package runtime

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	api "workflowmvp/tests/contract"
)

type step struct {
	api.StepInfo
	kind, owner, execution string
	attempts, limit        int
	firstDeadline          time.Time
	result                 *receipt
}

type receipt struct {
	status  api.StepStatus
	output  *api.ProtoEnvelope
	message string
}

func (s *step) enter(status api.StepStatus, message string, now time.Time) {
	s.Status, s.Message, s.StateChangedAtUnixMicro = status, message, now.UnixMicro()
}

func (s *step) active() bool { return s.Status == api.StepWaiting || s.Status == api.StepRunning }

type workflow struct {
	id         string
	status     api.WorkflowStatus
	reason     string
	steps      []*step
	output     api.ProtoEnvelope
	deadline   time.Time
	capacity   int
	resultStep string
}

func (w *workflow) close(status api.WorkflowStatus, reason string, now time.Time) {
	w.status, w.reason = status, reason
	for _, s := range w.steps {
		if s.active() || s.Status == api.StepReady || s.Status == api.StepBlocked {
			s.enter(api.StepCancelled, reason, now)
			if s.result == nil {
				s.owner, s.execution = "", ""
			}
		}
	}
}

type Runtime struct {
	mu            sync.Mutex
	workflows     map[string]*workflow
	lastSeen      map[string]time.Time
	nextExecution int64
}

func New() *Runtime {
	return &Runtime{workflows: make(map[string]*workflow), lastSeen: make(map[string]time.Time)}
}

func (r *Runtime) Submit(_ context.Context, q api.SubmitRequest) (api.SubmitResponse, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := time.Now()
	w := &workflow{id: fmt.Sprintf("wf-%d", len(r.workflows)+1), status: api.WorkflowRunning, deadline: now.Add(time.Minute), capacity: 2}
	add := func(name, kind string, state api.StepStatus, attempts int) {
		s := &step{StepInfo: api.StepInfo{Name: name}, kind: kind, limit: attempts}
		s.enter(state, "", now)
		w.steps = append(w.steps, s)
	}
	switch q.RequestType {
	case "contract.chain":
		add("remote", "enrich", api.StepReady, 1)
		add("after", "format", api.StepBlocked, 1)
		w.resultStep = "after"
	case "contract.skipped":
		add("remote", "enrich", api.StepSkipped, 1)
		add("after", "format", api.StepSkipped, 1)
		w.status = api.WorkflowSucceeded
	case "contract.timeout", "contract.active-deadline":
		add("slow", "enrich", api.StepReady, 3)
		w.resultStep = "slow"
		w.deadline = now.Add(40 * time.Millisecond)
		if q.RequestType == "contract.active-deadline" {
			w.deadline = now.Add(4 * time.Second)
		}
	case "contract.parallel", "contract.serial":
		add("retry", "retry", api.StepReady, 2)
		add("peer", "peer", api.StepReady, 1)
		add("missing", "missing", api.StepReady, 1)
		w.resultStep, w.capacity = "retry", 3
		if q.RequestType == "contract.serial" {
			w.capacity = 1
		}
	default:
		return api.SubmitResponse{}, fmt.Errorf("unsupported fixture request type %q", q.RequestType)
	}
	r.workflows[w.id] = w
	return api.SubmitResponse{WorkflowID: w.id, Status: api.WorkflowSubmitted}, nil
}

// Callers hold mu. Reads also drive maintenance in this reference fixture.
func (r *Runtime) lookup(id string) (*workflow, error) {
	w := r.workflows[id]
	if w == nil {
		return nil, errors.New("workflow not found")
	}
	return w, nil
}

func (r *Runtime) GetWorkflow(_ context.Context, id string) (api.WorkflowDetail, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	w, err := r.lookup(id)
	if err != nil {
		return api.WorkflowDetail{}, err
	}
	r.maintain(time.Now())
	d := api.WorkflowDetail{ID: w.id, Status: w.status, ErrorMessage: w.reason}
	for _, s := range w.steps {
		d.Steps = append(d.Steps, s.StepInfo)
	}
	return d, nil
}

func (r *Runtime) GetResult(_ context.Context, id string) (api.WorkflowResult, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	w, err := r.lookup(id)
	if err != nil {
		return api.WorkflowResult{}, err
	}
	r.maintain(time.Now())
	output := w.output
	output.Data = bytes.Clone(output.Data)
	return api.WorkflowResult{Status: w.status, Output: output, ErrorMessage: w.reason}, nil
}

func (r *Runtime) Cancel(_ context.Context, id string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	w, err := r.lookup(id)
	if err != nil {
		return err
	}
	if w.status == api.WorkflowRunning {
		w.close(api.WorkflowCancelled, "workflow cancelled", time.Now())
	}
	return nil
}
