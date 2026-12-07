package scheduler

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"workflow-server/workflow/internal/model"
	"workflow-server/workflow/scheduler/internal/store"
)

type TaskDefinition = model.TaskDefinition
type Step = model.Step

type CreateCommand struct {
	Type                              string
	Version, Priority, MaxConcurrency int
	Timeout                           time.Duration
	Input, Fallback                   model.ProtoEnvelope
	ResultTaskKey                     string
	Tasks                             []TaskDefinition
}
type Detail struct {
	Workflow model.Workflow
	Steps    []Step
}
type API interface {
	Create(context.Context, CreateCommand) (string, error)
	Get(context.Context, string) (model.Workflow, error)
	Detail(context.Context, string) (Detail, error)
	Cancel(context.Context, string) (bool, error)
}

var (
	ErrWorkflowNotFound = errors.New("workflow not found")
	ErrInvalidWorkflow  = store.ErrInvalidWorkflow
)

const (
	maxWorkflowTypeLen = 64
	maxTaskTypeLen     = 64
	maxTaskKeyLen      = 128
)

type Scheduler struct{ repo *store.Postgres }

func (s *Scheduler) Create(ctx context.Context, c CreateCommand) (string, error) {
	if c.Timeout <= 0 {
		return "", fmt.Errorf("%w: workflow timeout must be > 0", ErrInvalidWorkflow)
	}
	if c.MaxConcurrency <= 0 {
		return "", fmt.Errorf("%w: max_concurrency must be > 0", ErrInvalidWorkflow)
	}
	if c.MaxConcurrency > math.MaxInt32 {
		return "", fmt.Errorf("%w: max_concurrency %d exceeds %d", ErrInvalidWorkflow, c.MaxConcurrency, math.MaxInt32)
	}
	if len(c.Tasks) == 0 {
		return "", fmt.Errorf("%w: workflow requires at least one task", ErrInvalidWorkflow)
	}
	if utf8.RuneCountInString(c.Type) > maxWorkflowTypeLen {
		return "", fmt.Errorf("%w: workflow type exceeds %d characters", ErrInvalidWorkflow, maxWorkflowTypeLen)
	}
	if utf8.RuneCountInString(c.ResultTaskKey) > maxTaskKeyLen {
		return "", fmt.Errorf("%w: result_task_key exceeds %d characters", ErrInvalidWorkflow, maxTaskKeyLen)
	}
	if c.Version < math.MinInt32 || c.Version > math.MaxInt32 {
		return "", fmt.Errorf("%w: workflow version %d out of int32 range", ErrInvalidWorkflow, c.Version)
	}
	if c.Priority < math.MinInt32 || c.Priority > math.MaxInt32 {
		return "", fmt.Errorf("%w: workflow priority %d out of int32 range", ErrInvalidWorkflow, c.Priority)
	}
	id := newID()
	ts := make([]store.NewTask, 0, len(c.Tasks))
	for _, t := range c.Tasks {
		if utf8.RuneCountInString(t.Key) > maxTaskKeyLen {
			return "", fmt.Errorf("%w: step %q key exceeds %d characters", ErrInvalidWorkflow, t.Key, maxTaskKeyLen)
		}
		if strings.TrimSpace(t.Type) == "" {
			return "", fmt.Errorf("%w: step %q requires a non-empty task type", ErrInvalidWorkflow, t.Key)
		}
		if utf8.RuneCountInString(t.Type) > maxTaskTypeLen {
			return "", fmt.Errorf("%w: step %q task type exceeds %d characters", ErrInvalidWorkflow, t.Key, maxTaskTypeLen)
		}
		if t.Version < 1 || t.Version > math.MaxInt32 {
			return "", fmt.Errorf("%w: step %q has version %d, want 1..%d", ErrInvalidWorkflow, t.Key, t.Version, math.MaxInt32)
		}
		if t.Priority < math.MinInt32 || t.Priority > math.MaxInt32 {
			return "", fmt.Errorf("%w: step %q has priority %d out of int32 range", ErrInvalidWorkflow, t.Key, t.Priority)
		}
		if t.MaxAttempts > math.MaxInt32 {
			return "", fmt.Errorf("%w: step %q has max_attempts %d, want <= %d", ErrInvalidWorkflow, t.Key, t.MaxAttempts, math.MaxInt32)
		}
		if t.MaxAttempts <= 0 {
			t.MaxAttempts = 3
		}
		joinPolicy := t.JoinPolicy
		if joinPolicy == "" {
			joinPolicy = model.JoinPolicyAllSucceeded
		}
		if joinPolicy != model.JoinPolicyAllSucceeded && joinPolicy != model.JoinPolicyAllSettled {
			return "", fmt.Errorf("%w: step %q has unsupported join policy %q", ErrInvalidWorkflow, t.Key, t.JoinPolicy)
		}
		ts = append(ts, store.NewTask{ID: newID(), Key: t.Key, Type: t.Type, Version: t.Version,
			DependsOn: t.DependsOn, JoinPolicy: joinPolicy, Priority: t.Priority, MaxAttempts: t.MaxAttempts})
	}
	err := s.repo.CreateWorkflow(ctx, model.Workflow{ID: id, Type: c.Type, Version: c.Version, Priority: c.Priority, MaxConcurrency: c.MaxConcurrency,
		Input: c.Input, Fallback: c.Fallback, ResultTaskKey: c.ResultTaskKey}, c.Timeout, ts)
	return id, err
}
func (s *Scheduler) Get(ctx context.Context, id string) (model.Workflow, error) {
	w, err := s.repo.GetWorkflow(ctx, id)
	return w, mapNotFound(err)
}
func (s *Scheduler) Detail(ctx context.Context, id string) (Detail, error) {
	w, vs, e := s.repo.WorkflowDetail(ctx, id)
	if e != nil {
		return Detail{}, mapNotFound(e)
	}
	return Detail{Workflow: w, Steps: vs}, nil
}
func (s *Scheduler) Cancel(ctx context.Context, id string) (bool, error) {
	ok, err := s.repo.CancelWorkflow(ctx, id)
	return ok, mapNotFound(err)
}
func mapNotFound(err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrWorkflowNotFound
	}
	return err
}
func newID() string {
	var b [16]byte
	if _, e := rand.Read(b[:]); e != nil {
		panic(e)
	}
	return hex.EncodeToString(b[:])
}

func NewPostgres(db *pgxpool.Pool) *Scheduler { return &Scheduler{repo: &store.Postgres{DB: db}} }
