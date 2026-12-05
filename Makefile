PROTOC ?= protoc

.PHONY: proto test _test-checks demo-help

proto:
	$(PROTOC) \
	  --go_out=. --go_opt=module=workflowmvp \
	  -I proto \
	  proto/demo/demo.proto \
	  proto/workflow/worker/worker.proto
	$(PROTOC) --go-grpc_out=. --go-grpc_opt=module=workflowmvp \
	  -I proto proto/workflow/worker/worker.proto

test: SHELL := /bin/bash
test:
	@set -o pipefail; \
	$(MAKE) --no-print-directory _test-checks 2>&1 | \
	awk '{ print; fflush() } \
	     /(^|[^[:alnum:]_])ERROR([^[:alnum:]_]|$$)/ { errors++ } \
	     END { if (errors) { print "make test failed: " errors " ERROR log line(s)"; exit 1 } }'

_test-checks:
	bash tests/scripts/test-postgres-contract.sh ./...

demo-help:
	@echo "1. make proto"
	@echo '2. psql "$$DATABASE_URL" -f schema.sql'
	@echo "3. go run ./cmd/app"
	@echo "4. go run ./cmd/demo/pull-worker -scheduler 127.0.0.1:9090 -slots 2"
	@echo "5. go run ./cmd/demo/async-client"

.PHONY: pbt e2e-perf
pbt:
	WORKFLOW_PBT_ROUNDS=$${WORKFLOW_PBT_ROUNDS:-50} bash tests/scripts/test-postgres-contract.sh ./tests/contract_postgres -run '^TestStatefulPBT'

e2e-perf:
	@bash -c 'set -o pipefail; \
	E2E_PERF=1 GO_TEST_RACE=0 bash tests/scripts/test-postgres-contract.sh ./tests/e2e -run "^TestE2EPerf" 2>&1 | \
	awk "{ print; fflush() } /(^|[^[:alnum:]_])ERROR([^[:alnum:]_]|$$)/ { errors++ } END { if (errors) { print \"make e2e-perf failed: \" errors \" ERROR log line(s)\"; exit 1 } }"'
