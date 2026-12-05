#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
# Keep the Compose project directory at the repository root after moving the file.
docker compose --project-directory . -f tests/docker-compose.test.yml up -d postgres
trap 'docker compose --project-directory . -f tests/docker-compose.test.yml down -v' EXIT
until docker compose --project-directory . -f tests/docker-compose.test.yml exec -T postgres pg_isready -U postgres -d workflow_test >/dev/null; do sleep 1; done
docker compose --project-directory . -f tests/docker-compose.test.yml exec -T postgres psql -U postgres -d workflow_test < schema.sql
export TEST_DATABASE_URL='postgres://postgres:postgres@127.0.0.1:54329/workflow_test?sslmode=disable'
if [ "$#" -eq 0 ]; then
  set -- ./tests/contract_postgres
fi
if [ "${GO_TEST_RACE:-1}" = "0" ]; then
  go test -count=1 -vet=all -v "$@"
else
  go test -race -count=1 -vet=all -v "$@"
fi
