package scheduler

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"workflow-server/workflow"
	"workflow-server/workflow/scheduler/internal/store"
)

var _ workflow.Service = (*Scheduler)(nil)

const (
	maxWorkflowTypeLen = 64
	maxTaskTypeLen     = 64
	maxTaskKeyLen      = 128
	defaultListLimit   = 20
	maxListLimit       = 100
)

type Scheduler struct{ repo *store.Postgres }

func NewPostgres(db *pgxpool.Pool) *Scheduler { return &Scheduler{repo: &store.Postgres{DB: db}} }

func (s *Scheduler) Create(ctx context.Context, c workflow.CreateRequest) (string, error) {
	if c.Timeout <= 0 {
		return "", invalidErr("workflow timeout must be > 0")
	}
	if err := checkIntRange("max_concurrency", c.MaxConcurrency, 1, math.MaxInt32); err != nil {
		return "", err
	}
	if len(c.Tasks) == 0 {
		return "", invalidErr("workflow requires at least one task")
	}
	if utf8.RuneCountInString(c.Type) > maxWorkflowTypeLen {
		return "", invalidErr("workflow type exceeds %d characters", maxWorkflowTypeLen)
	}
	if utf8.RuneCountInString(c.ResultTaskKey) > maxTaskKeyLen {
		return "", invalidErr("result_task_key exceeds %d characters", maxTaskKeyLen)
	}
	if err := checkIntRange("workflow version", c.Version, math.MinInt32, math.MaxInt32); err != nil {
		return "", err
	}
	if err := checkIntRange("workflow priority", c.Priority, math.MinInt32, math.MaxInt32); err != nil {
		return "", err
	}
	ts := make([]store.NewTask, len(c.Tasks))
	for i, t := range c.Tasks {
		if utf8.RuneCountInString(t.Key) > maxTaskKeyLen {
			return "", invalidErr("step %q key exceeds %d characters", t.Key, maxTaskKeyLen)
		}
		if strings.TrimSpace(t.Type) == "" {
			return "", invalidErr("step %q requires a non-empty task type", t.Key)
		}
		if utf8.RuneCountInString(t.Type) > maxTaskTypeLen {
			return "", invalidErr("step %q task type exceeds %d characters", t.Key, maxTaskTypeLen)
		}
		if err := checkIntRange(fmt.Sprintf("step %q version", t.Key), t.Version, 1, math.MaxInt32); err != nil {
			return "", err
		}
		if err := checkIntRange(fmt.Sprintf("step %q priority", t.Key), t.Priority, math.MinInt32, math.MaxInt32); err != nil {
			return "", err
		}
		if t.MaxAttempts > math.MaxInt32 {
			return "", invalidErr("step %q max_attempts %d exceeds %d", t.Key, t.MaxAttempts, math.MaxInt32)
		}
		if t.MaxAttempts <= 0 {
			t.MaxAttempts = 3
		}
		if t.JoinPolicy == "" {
			t.JoinPolicy = workflow.JoinPolicyAllSucceeded
		}
		if t.JoinPolicy != workflow.JoinPolicyAllSucceeded && t.JoinPolicy != workflow.JoinPolicyAllSettled {
			return "", invalidErr("step %q has unsupported join policy %q", t.Key, t.JoinPolicy)
		}
		ts[i] = store.NewTask{ID: newID(), TaskDefinition: t}
	}
	id := newID()
	return id, s.repo.CreateWorkflow(ctx, id, c, ts)
}

func (s *Scheduler) Get(ctx context.Context, id string) (workflow.Info, error) {
	info, _, err := s.repo.GetWorkflow(ctx, id)
	return info, mapNotFound(err)
}

func (s *Scheduler) GetResult(ctx context.Context, id string) (workflow.Result, error) {
	info, out, err := s.repo.GetWorkflow(ctx, id)
	return workflow.Result{Status: info.Status, Output: out, ErrorMessage: info.ErrorMessage}, mapNotFound(err)
}

func (s *Scheduler) Detail(ctx context.Context, id string) (workflow.Detail, error) {
	d, err := s.repo.WorkflowDetail(ctx, id)
	return d, mapNotFound(err)
}

func (s *Scheduler) Cancel(ctx context.Context, id string) (bool, error) {
	ok, err := s.repo.CancelWorkflow(ctx, id)
	return ok, mapNotFound(err)
}

func (s *Scheduler) List(ctx context.Context, req workflow.ListRequest) (workflow.ListResult, error) {
	if req.Status != "" {
		switch req.Status {
		case workflow.Running, workflow.Succeeded, workflow.Failed, workflow.Cancelled:
		default:
			return workflow.ListResult{}, invalidErr("unsupported workflow status filter %q", req.Status)
		}
	}
	if utf8.RuneCountInString(req.Type) > maxWorkflowTypeLen {
		return workflow.ListResult{}, invalidErr("workflow type filter exceeds %d characters", maxWorkflowTypeLen)
	}
	limit := req.Limit
	if limit == 0 {
		limit = defaultListLimit
	}
	if limit < 0 || limit > maxListLimit {
		return workflow.ListResult{}, invalidErr("list limit %d out of range 1..%d", req.Limit, maxListLimit)
	}
	var cursorAt *time.Time
	var cursorID string
	if req.Cursor != "" {
		at, id, err := decodeListCursor(req.Cursor)
		if err != nil {
			return workflow.ListResult{}, invalidErr("invalid list cursor")
		}
		cursorAt = &at
		cursorID = id
	}
	items, hasMore, err := s.repo.ListWorkflows(ctx, req.Status, req.Type, cursorAt, cursorID, limit)
	if err != nil {
		return workflow.ListResult{}, err
	}
	var nextCursor string
	if hasMore && len(items) > 0 {
		last := items[len(items)-1]
		nextCursor = encodeListCursor(last.CreatedAt, last.ID)
	}
	return workflow.ListResult{Items: items, NextCursor: nextCursor}, nil
}

func (s *Scheduler) RetryStep(ctx context.Context, workflowID, stepKey string, req workflow.RetryStepRequest) error {
	if strings.TrimSpace(stepKey) == "" {
		return invalidErr("step key is required")
	}
	if req.Timeout < 0 {
		return invalidErr("retry timeout must be >= 0")
	}
	return s.repo.RetryFailedStep(ctx, workflowID, stepKey, req.Timeout)
}

func encodeListCursor(createdAt time.Time, id string) string {
	raw := strconv.FormatInt(createdAt.UTC().UnixMicro(), 10) + ":" + id
	return base64.RawURLEncoding.EncodeToString([]byte(raw))
}

func decodeListCursor(cursor string) (time.Time, string, error) {
	raw, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil {
		return time.Time{}, "", err
	}
	tsPart, id, ok := strings.Cut(string(raw), ":")
	if !ok || id == "" {
		return time.Time{}, "", errors.New("malformed cursor")
	}
	us, err := strconv.ParseInt(tsPart, 10, 64)
	if err != nil {
		return time.Time{}, "", err
	}
	return time.UnixMicro(us).UTC(), id, nil
}

func invalidErr(format string, args ...any) error {
	return fmt.Errorf("%w: "+format, append([]any{workflow.ErrInvalidWorkflow}, args...)...)
}

func checkIntRange(field string, v, lo, hi int) error {
	if v < lo || v > hi {
		return invalidErr("%s %d out of range %d..%d", field, v, lo, hi)
	}
	return nil
}

func mapNotFound(err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return workflow.ErrWorkflowNotFound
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
