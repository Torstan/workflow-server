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

_test-checks: verify-formal
	bash tests/scripts/test-postgres-contract.sh ./...

demo-help:
	@echo "1. make proto"
	@echo '2. psql "$$DATABASE_URL" -f schema.sql'
	@echo "3. go run ./cmd/app"
	@echo "4. go run ./cmd/demo/pull-worker -scheduler 127.0.0.1:9090 -slots 2"
	@echo "5. go run ./cmd/demo/async-client"

.PHONY: contract-test pbt
contract-test:
	go test ./tests/contract -v

pbt:
	WORKFLOW_PBT_ROUNDS=$${WORKFLOW_PBT_ROUNDS:-50} bash tests/scripts/test-postgres-contract.sh ./tests/contract_postgres -run '^TestStatefulPBT'

.PHONY: verify-formal
verify-formal:
	docker run --rm --platform linux/amd64 -v "$(CURDIR):/src:ro" \
		ghcr.io/viperproject/gobra@sha256:11876e2d20efe71560db6fa963ed4d537b0c0e7ca277e9416a17e2b4d0aa1910 \
		--overflow --int32 --checkConsistency --onlyFilesWithHeader \
		--module workflowmvp -I /src \
		-p /src/workflow/scheduler/internal/store \
		   /src/business/app \
		   /src/workflow/worker
