package contract_test

import (
	"bytes"
	"context"
	"math"
	"strconv"
	"strings"
	"testing"
	"time"

	api "workflowmvp/tests/contract"
)

type stepReport struct {
	owner                     string
	assignment                api.Assignment
	status                    api.StepStatus
	output                    *api.ProtoEnvelope
	message                   string
	pullStarted, pullReturned time.Time
	lastHeartbeat             time.Time
}

func TestSingleSchedulerTwoSteps(t *testing.T) {
	for _, tc := range []struct {
		name     string
		serial   bool
		second   api.StepStatus
		workflow api.WorkflowStatus
	}{
		{"serial/both_succeed", true, api.StepSucceeded, api.WorkflowSucceeded},
		{"serial/second_fails", true, api.StepFailed, api.WorkflowFailed},
		{"parallel/both_succeed", false, api.StepSucceeded, api.WorkflowSucceeded},
		{"parallel/second_fails", false, api.StepFailed, api.WorkflowFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			f := newTwoStepWorkflow(t, ctx, tc.serial)
			input := api.ProtoEnvelope{TypeURL: f.request.Input.TypeURL, Data: f.request.Input.Data}
			firstOutput := &api.ProtoEnvelope{TypeURL: input.TypeURL, Data: []byte("\x0a\x06middle")}
			reports := [2]stepReport{
				{owner: "worker-a", status: api.StepSucceeded, output: firstOutput},
				{owner: "worker-b", status: tc.second},
			}
			if tc.second == api.StepFailed {
				reports[1].message = "publish rejected"
			} else {
				reports[1].output = &api.ProtoEnvelope{TypeURL: "type.googleapis.com/google.protobuf.BytesValue", Data: []byte("\x0a\x04done")}
			}

			start := func(i int, want api.ProtoEnvelope, active int) {
				t.Helper()
				step, r := f.request.Tasks[i], &reports[i]
				r.pullStarted = f.databaseTime(t, ctx)
				r.assignment = pull(t, ctx, f.worker, r.owner, step.Type)
				r.pullReturned = f.databaseTime(t, ctx)
				work := r.assignment
				if work.WorkflowID != f.id || work.StepName != step.Key ||
					work.Input.TypeURL != want.TypeURL || !bytes.Equal(work.Input.Data, want.Data) {
					t.Fatalf("assignment for %s/%s = %+v, want input %+v", f.id, step.Key, work, want)
				}
				f.checkReservedFields(t, ctx, *r)
				heartbeatStarted := time.Now()
				if lost, err := f.worker.Heartbeat(ctx, r.owner, work.ExecutionID); err != nil || len(lost) != 0 {
					t.Fatalf("heartbeat for %s: cancelled=%v err=%v", step.Key, lost, err)
				}
				last, online, err := f.worker.WorkerStatus(ctx, r.owner)
				if err != nil || !online || last.UnixMicro() < min(heartbeatStarted.UnixMicro(), r.pullReturned.UnixMicro()) {
					t.Fatalf("worker %s after heartbeat: last=%v online=%t err=%v", r.owner, last, online, err)
				}
				r.lastHeartbeat = last
				f.checkRunningFields(t, ctx, *r, active)
			}
			finish := func(r stepReport) {
				t.Helper()
				if err := f.worker.Report(ctx, r.owner, r.assignment, r.status, r.output, r.message); err != nil {
					t.Fatalf("report %s for %s: %v", r.status, r.assignment.StepName, err)
				}
			}

			f.checkBeforeFirstPull(t, ctx)
			start(0, input, 1)
			if tc.serial {
				f.checkStepStates(t, ctx, api.WorkflowRunning, api.StepRunning, api.StepBlocked)
				second := f.request.Tasks[1]
				if got, err := f.worker.Pull(ctx, reports[1].owner, second.Type, int32(second.Version)); err != nil || got != nil {
					t.Fatalf("second step while its prerequisite is running: got %+v, err=%v", got, err)
				}
			} else {
				start(1, input, 2)
				f.checkStepStates(t, ctx, api.WorkflowRunning, api.StepRunning, api.StepRunning)
			}
			finish(reports[0])
			if tc.serial {
				start(1, *firstOutput, 1)
			}
			f.checkStepStates(t, ctx, api.WorkflowRunning, api.StepSucceeded, api.StepRunning)
			finish(reports[1])

			terminal := f.terminalResult(t, ctx)
			var wantOutput api.ProtoEnvelope
			if reports[1].output != nil {
				wantOutput = *reports[1].output
			}
			if api.WorkflowStatus(terminal.Status) != tc.workflow || terminal.Output.TypeURL != wantOutput.TypeURL || !bytes.Equal(terminal.Output.Data, wantOutput.Data) {
				t.Fatalf("terminal result = %+v, want %s with output %+v", terminal, tc.workflow, wantOutput)
			}
			if (terminal.ErrorMessage != "") != (tc.workflow == api.WorkflowFailed) {
				t.Errorf("workflow %s has status %s and error message %q", f.id, terminal.Status, terminal.ErrorMessage)
			}
			steps := f.checkStepStates(t, ctx, tc.workflow, api.StepSucceeded, tc.second)
			for _, r := range reports {
				if got := steps[r.assignment.StepName].Message; got != r.message {
					t.Errorf("message for %s = %q, want %q", r.assignment.StepName, got, r.message)
				}
			}
			f.checkTerminalFields(t, ctx, reports, steps, api.WorkflowResult{Status: tc.workflow, Output: wantOutput, ErrorMessage: terminal.ErrorMessage})
		})
	}
}

func TestCreateRejectsUnpullableStepVersion(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	f := newTwoStepWorkflow(t, ctx, false)
	step := &f.request.Tasks[1]
	invalid := []int{0, -1}
	if strconv.IntSize > 32 {
		maxVersion := int(math.MaxInt32)
		invalid = append(invalid, maxVersion+1)
	}
	for _, version := range invalid {
		step.Version = version
		id, err := f.service.Create(ctx, f.request)
		if id != "" || err == nil || !strings.Contains(err.Error(), step.Key) || !strings.Contains(err.Error(), strconv.Itoa(version)) {
			t.Errorf("create with %s version %d: got id=%q err=%v, want empty ID and error identifying the step and version", step.Key, version, id, err)
		}
	}
	step.Version = math.MaxInt32
	id, err := f.service.Create(ctx, f.request)
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool {
		work, err := f.worker.Pull(ctx, "B", step.Type, math.MaxInt32)
		if err != nil {
			t.Fatal(err)
		}
		return work != nil && work.WorkflowID == id && work.StepName == step.Key
	})
}

func (f twoStepFixture) checkStepStates(t *testing.T, ctx context.Context, status api.WorkflowStatus, first, second api.StepStatus) map[string]api.StepInfo {
	t.Helper()
	d, err := f.service.Detail(ctx, f.id)
	if err != nil {
		t.Fatal(err)
	}
	steps := make(map[string]api.StepInfo)
	for _, s := range d.Steps {
		steps[s.Name] = api.StepInfo{Name: s.Name, Status: api.StepStatus(s.Status), Message: s.Message, StateChangedAtUnixMicro: s.StateChangedAtUnixMicro}
	}
	if d.Info.ID != f.id || api.WorkflowStatus(d.Info.Status) != status || len(d.Steps) != 2 ||
		steps["first"].Status != first || steps["second"].Status != second {
		t.Fatalf("workflow detail = %+v, want %s with first=%s and second=%s", d, status, first, second)
	}
	return steps
}
