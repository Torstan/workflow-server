package app

import (
	"context"
	"errors"
	"slices"
	"sync"

	"workflowmvp/business/contract"
	"workflowmvp/workflow"
)

// Service creates workflows from registered business request types.
type Service struct {
	Workflow    workflow.Service
	mu          sync.RWMutex
	builders    map[string]Builder
	submissions map[string]submission
}

type submission struct {
	callback contract.CallbackSpec
	watchers []*CompletionWatcher
}

type Request struct {
	RequestID string
	Type      string
	Payload   workflow.ProtoEnvelope
	Callback  contract.CallbackSpec
}
type Accepted struct {
	WorkflowID string
	Status     string
}
type Builder interface {
	Build(context.Context, Request) (workflow.CreateRequest, error)
}

func New(w workflow.Service) *Service {
	return &Service{Workflow: w, builders: map[string]Builder{}, submissions: map[string]submission{}}
}
func (s *Service) Register(requestType string, b Builder) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.builders[requestType] = b
}
func (s *Service) Submit(ctx context.Context, r Request) (Accepted, error) {
	s.mu.RLock()
	b := s.builders[r.Type]
	s.mu.RUnlock()
	if b == nil {
		return Accepted{}, errors.New("unsupported request type")
	}
	def, err := b.Build(ctx, r)
	if err != nil {
		return Accepted{}, err
	}
	id, err := s.Workflow.Create(ctx, def)
	if err != nil {
		return Accepted{}, err
	}
	if r.Callback.Target != "" {
		s.mu.Lock()
		s.submissions[id] = submission{callback: r.Callback}
		s.mu.Unlock()
	}
	return Accepted{WorkflowID: id, Status: "SUBMITTED"}, nil
}

// Submission returns the callback configuration registered for the workflow.
func (s *Service) Submission(id string) (contract.CallbackSpec, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	v, ok := s.submissions[id]
	return v.callback, ok
}

func (s *Service) trackSubmission(id string, watcher *CompletionWatcher) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if sub, ok := s.submissions[id]; ok && !slices.Contains(sub.watchers, watcher) {
		sub.watchers = append(sub.watchers, watcher)
		s.submissions[id] = sub
	}
}

func (s *Service) trackedSubmissionIDs(watcher *CompletionWatcher) []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	ids := make([]string, 0, len(s.submissions))
	for id, sub := range s.submissions {
		if slices.Contains(sub.watchers, watcher) {
			ids = append(ids, id)
		}
	}
	return ids
}

func (s *Service) Forget(id string) { s.mu.Lock(); delete(s.submissions, id); s.mu.Unlock() }
