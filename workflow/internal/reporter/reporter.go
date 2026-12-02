package reporter

import (
	"context"
	"fmt"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/anypb"
	"workflowmvp/workflow/internal/model"
)

type Reporter interface {
	Report(context.Context, model.Workflow) error
}
type RemoteGRPC struct {
	Conn   grpc.ClientConnInterface
	Method string
}

func (r *RemoteGRPC) Report(ctx context.Context, w model.Workflow) error {
	if r.Method == "" {
		r.Method = "/workflow.callback.Callback/Report"
	}
	ctx = metadata.AppendToOutgoingContext(ctx, "x-workflow-id", w.ID, "x-workflow-type", w.Type, "x-workflow-version", fmt.Sprint(w.Version), "x-workflow-status", string(w.Status), "idempotency-key", w.ID)
	a := &anypb.Any{TypeUrl: w.Result.TypeURL, Value: w.Result.Data}
	return r.Conn.Invoke(ctx, r.Method, a, &anypb.Any{})
}
