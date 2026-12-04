package scheduler

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"workflowmvp/workflow/internal/model"
	"workflowmvp/workflow/scheduler/internal/store"
	"workflowmvp/workflow/scheduler/runtime"
)

type TaskDefinition struct {
	Key, Type             string
	Version               int
	DependsOn             []string
	JoinPolicy            model.JoinPolicy
	Priority, MaxAttempts int
}
type CreateCommand struct {
	Type                              string
	Version, Priority, MaxConcurrency int
	Timeout                           time.Duration
	Input, Fallback                   model.ProtoEnvelope
	ResultTaskKey                     string
	Tasks                             []TaskDefinition
}
type Step struct {
	Name    string
	Status  model.Status
	Message string
	// StateChangedAtUnixMicro is when the step last entered its current status.
	StateChangedAtUnixMicro int64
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

var ErrWorkflowNotFound = errors.New("workflow not found")

type Scheduler struct{ repo *store.Postgres }

func New(repo *store.Postgres) *Scheduler { return &Scheduler{repo: repo} }

func (s *Scheduler) Create(ctx context.Context, c CreateCommand) (string, error) {
	if c.Timeout <= 0 {
		return "", errors.New("workflow timeout must be > 0")
	}
	if c.MaxConcurrency <= 0 {
		return "", errors.New("max_concurrency must be > 0")
	}
	id := newID()
	ts := make([]store.NewTask, 0, len(c.Tasks))
	for _, t := range c.Tasks {
		if t.Version < 1 || t.Version > math.MaxInt32 {
			return "", fmt.Errorf("step %q has version %d, want 1..%d", t.Key, t.Version, math.MaxInt32)
		}
		if t.MaxAttempts <= 0 {
			t.MaxAttempts = 3
		}
		joinPolicy := t.JoinPolicy
		if joinPolicy == "" {
			joinPolicy = model.JoinPolicyAllSucceeded
		}
		if joinPolicy != model.JoinPolicyAllSucceeded && joinPolicy != model.JoinPolicyAllSettled {
			return "", fmt.Errorf("step %q has unsupported join policy %q", t.Key, t.JoinPolicy)
		}
		ts = append(ts, store.NewTask{ID: newID(), Key: t.Key, Type: t.Type, Version: t.Version,
			DependsOn: t.DependsOn, JoinPolicy: joinPolicy, Priority: t.Priority, MaxAttempts: t.MaxAttempts})
	}
	err := s.repo.CreateWorkflow(ctx, model.Workflow{ID: id, Type: c.Type, Version: c.Version, Priority: c.Priority, MaxConcurrency: c.MaxConcurrency,
		Input: c.Input, Fallback: c.Fallback, DeadlineAt: time.Now().Add(c.Timeout), ResultTaskKey: c.ResultTaskKey}, ts)
	return id, err
}
func (s *Scheduler) Get(ctx context.Context, id string) (model.Workflow, error) {
	w, err := s.repo.GetWorkflow(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		err = errors.Join(ErrWorkflowNotFound, err)
	}
	return w, err
}
func (s *Scheduler) Detail(ctx context.Context, id string) (Detail, error) {
	w, vs, e := s.repo.WorkflowDetail(ctx, id)
	if e != nil {
		return Detail{}, e
	}
	d := Detail{Workflow: w}
	for _, v := range vs {
		d.Steps = append(d.Steps, Step(v))
	}
	return d, nil
}
func (s *Scheduler) Cancel(ctx context.Context, id string) (bool, error) {
	return s.repo.CancelWorkflow(ctx, id)
}
func newID() string {
	var b [16]byte
	if _, e := rand.Read(b[:]); e != nil {
		panic(e)
	}
	return hex.EncodeToString(b[:])
}

func NewPostgres(db *pgxpool.Pool) *Scheduler { return New(&store.Postgres{DB: db}) }

type RunConfig = engine.Config

func (s *Scheduler) Run(ctx context.Context, c RunConfig) error {
	eng := &engine.Engine{Store: s.repo, Log: slog.Default(), Config: c}
	return eng.Run(ctx)
}
