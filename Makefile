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
	@echo "4. POST /v1/submit with type=demo.process, a google.protobuf.StringValue payload, and callback_url"
	@echo "Ready business steps wait until cancellation or the workflow deadline."

.PHONY: contract-test
contract-test:
	go test ./tests/contract -v
