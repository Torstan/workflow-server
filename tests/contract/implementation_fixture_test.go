package contract_test

import (
	"testing"

	api "workflowmvp/tests/contract"
	ref "workflowmvp/tests/internal/runtime"
)

func newClient(*testing.T) api.Client { return ref.New() }

func newWorkers(*testing.T) (api.Client, [2]api.WorkerEndpoint) {
	r := ref.New()
	return r, [2]api.WorkerEndpoint{r, r}
}
