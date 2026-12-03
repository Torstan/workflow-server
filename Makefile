PROTOC ?= protoc

.PHONY: proto test demo-help

proto:
	$(PROTOC) \
	  --go_out=. --go_opt=module=workflowmvp \
	  -I proto \
	  proto/demo/demo.proto \
	  proto/workflow/api/workflow.proto \
	  proto/workflow/worker/worker.proto \
	  proto/business/api/backend.proto
	$(PROTOC) --go-grpc_out=. --go-grpc_opt=module=workflowmvp \
	  -I proto proto/workflow/worker/worker.proto

test:
	go test ./...

demo-help:
	@echo "1. make proto"
	@echo '2. psql "$$DATABASE_URL" -f schema.sql'
	@echo "3. go run ./cmd/app"
	@echo "4. go run ./cmd/demo/pull-worker -scheduler 127.0.0.1:9090 -slots 2"
	@echo "5. go run ./cmd/demo/async-client"

.PHONY: contract-test
contract-test:
	go test ./tests/contract -v
