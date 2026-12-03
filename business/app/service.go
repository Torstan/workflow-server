package app

import (
	"context"
	"errors"
	"sync"

	"workflowmvp/business/contract"
	"workflowmvp/workflow"
)

// Service is the business-layer facade used by both HTTP and gRPC ingress.
// It decides which workflow to create from request type. It never schedules tasks.
type Service struct {
	Workflow    workflow.Service
	mu          sync.RWMutex
	builders    map[string]Builder
	submissions map[string]contract.Submission
}
type Request struct {
	RequestID string
	Type      string
	Payload   contract.ProtoEnvelope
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
	return &Service{Workflow: w, builders: map[string]Builder{}, submissions: map[string]contract.Submission{}}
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
		s.submissions[id] = contract.Submission{RequestID: r.RequestID, WorkflowID: id, Callback: r.Callback}
		s.mu.Unlock()
	}
	return Accepted{WorkflowID: id, Status: "SUBMITTED"}, nil
}
func (s *Service) Submission(id string) (contract.Submission, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	v, ok := s.submissions[id]
	return v, ok
}
func (s *Service) Forget(id string) { s.mu.Lock(); delete(s.submissions, id); s.mu.Unlock() }
