package contract_test

import (
	"testing"

	api "workflowmvp/tests/contract"
	ref "workflowmvp/tests/internal/runtime"
)

func newClient(*testing.T) api.Client { return ref.New() }
