package app

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"sync"

	"workflowmvp/workflow"
)

// ErrInvalidRequest marks caller input or callback configuration errors mapped to HTTP 400.
var ErrInvalidRequest = errors.New("invalid request")

// Service creates workflows from registered business request types.
type Service struct {
	Workflow    workflow.Service
	mu          sync.RWMutex
	builders    map[string]Builder
	submissions map[string]CallbackSpec
}

type Request struct {
	Type     string
	Payload  workflow.ProtoEnvelope
	Callback CallbackSpec
}
type Accepted struct {
	WorkflowID string
	Status     string
}
type Builder interface {
	Build(context.Context, Request) (workflow.CreateRequest, error)
}

func New(w workflow.Service) *Service {
	return &Service{Workflow: w, builders: map[string]Builder{}, submissions: map[string]CallbackSpec{}}
}
func (s *Service) Register(requestType string, b Builder) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.builders[requestType] = b
}
func (s *Service) Submit(ctx context.Context, r Request) (Accepted, error) {
	if err := validateCallback(r.Callback); err != nil {
		return Accepted{}, err
	}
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
	if r.Callback.Target != "" {
		s.mu.Lock()
		s.submissions[id] = r.Callback
		s.mu.Unlock()
	}
	return Accepted{WorkflowID: id, Status: "SUBMITTED"}, nil
}

func validateCallback(cb CallbackSpec) error {
	if cb.Target == "" {
		return nil
	}
	switch cb.Kind {
	case CallbackHTTP:
		u, err := url.ParseRequestURI(cb.Target)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" {
			return fmt.Errorf("%w: invalid http callback url", ErrInvalidRequest)
		}
		if port := u.Port(); port != "" {
			n, err := strconv.Atoi(port)
			if err != nil || n < 1 || n > 65535 {
				return fmt.Errorf("%w: invalid http callback url", ErrInvalidRequest)
			}
		}
		return nil
	case CallbackGRPC:
		if !cb.Insecure {
			return fmt.Errorf("%w: MVP callback grpc requires insecure=true", ErrInvalidRequest)
		}
		return nil
	default:
		return fmt.Errorf("%w: unsupported callback kind %q", ErrInvalidRequest, cb.Kind)
	}
}

// Submission returns the callback configuration registered for the workflow.
func (s *Service) Submission(id string) (CallbackSpec, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	callback, ok := s.submissions[id]
	return callback, ok
}

func (s *Service) submissionIDs() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	ids := make([]string, 0, len(s.submissions))
	for id := range s.submissions {
		ids = append(ids, id)
	}
	return ids
}

func (s *Service) Forget(id string) { s.mu.Lock(); delete(s.submissions, id); s.mu.Unlock() }
