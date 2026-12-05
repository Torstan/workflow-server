package app

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"workflowmvp/workflow"
)

// ErrInvalidRequest marks caller input errors mapped to HTTP 400.
var ErrInvalidRequest = errors.New("invalid request")

// Service creates workflows from registered business request types.
type Service struct {
	Workflow workflow.Service
	mu       sync.RWMutex
	builders map[string]Builder
}

type Request struct {
	Type    string
	Payload workflow.ProtoEnvelope
}
type Accepted struct {
	WorkflowID string
	Status     string
}
type Builder interface {
	Build(context.Context, Request) (workflow.CreateRequest, error)
}

func New(w workflow.Service) *Service {
	return &Service{Workflow: w, builders: map[string]Builder{}}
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
		return Accepted{}, fmt.Errorf("%w: unsupported request type", ErrInvalidRequest)
	}
	def, err := b.Build(ctx, r)
	if err != nil {
		return Accepted{}, fmt.Errorf("%w: %w", ErrInvalidRequest, err)
	}
	id, err := s.Workflow.Create(ctx, def)
	if err != nil {
		return Accepted{}, err
	}
	return Accepted{WorkflowID: id, Status: "SUBMITTED"}, nil
}
