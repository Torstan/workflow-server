# Architecture Rules

1. User requests create Workflows. There is no public CreateTask/RunTask/RetryTask API.
2. Only Scheduler-owned code may read or write workflow and task state. Transactions that change both during cancellation or expiry lock the workflow first.
3. Steps declare business type, version, input bindings, dependencies, conditions and policy. The Scheduler prepares eligible steps and advances the DAG. This version has no consumer of ready business steps.
4. Public APIs expose Workflow and Step semantics. Database row IDs, lock ownership, scheduling queries and retry machinery are internal.
5. Final-workflow notification belongs to the business layer. Delivery failures leave the committed workflow result available for queries.
6. Behavior assertions import only `workflowmvp/tests/contract`. Wire assertions may use generated protobuf packages. Implementation adapters start the system. Contract assertions never query PostgreSQL or call internal scheduling functions.
7. Write contract tests before changing behavior. Update expectations when the public contract changes. The in-memory and PostgreSQL suites share byte-for-byte identical `suite_test.go` and `workflow_contract_test.go`.

## Current topology

`cmd/app` runs HTTP business submission, scheduler maintenance and final notification. A builder supplies the DAG. Through `workflow.Service`, Scheduler creates the workflow, its steps and dependency edges in one transaction. The handler records the callback destination and tracking ID before returning HTTP 202. Detail, result and cancellation are available through the Go service.

On each maintenance cycle, Scheduler expires workflows, checks dependencies, evaluates conditions, binds inputs and reconciles terminal outcomes. A prepared step stays READY. Workflow cancellation or the total deadline cancels unfinished steps. The deadline also stores the configured fallback. A chain of skipped steps can finish during maintenance. The periodic workflow report and the business notification are separate operations.

Only packages below `workflow/scheduler` can import `workflow/scheduler/internal/store`. The PostgreSQL fixture starts real Scheduler instances. The business layer and its notifier use public workflow operations.

The worker execution protocol is a separate implementation step. Its public result payload remains defined in `worker.proto`. The same file declares the existing final-workflow notification RPC used by external business receivers. See [D005](DECISIONS.md#d005-分两步替换步骤执行机制), the [architecture diagram](architecture.html), the [test contract](tests/contract/contract.go) and the [runtime instructions](README.md).
