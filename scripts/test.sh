#!/usr/bin/env bash
# Runs gofmt/vet/tests against real PostgreSQL + RabbitMQ.
# Starts compose infra services when Docker is available; uses local Go if
# installed, otherwise runs golang:1.23-alpine in a container.
set -euo pipefail
cd "$(dirname "$0")/.."

LINT_ONLY=0
[[ "${1:-}" == "--lint-only" ]] && LINT_ONLY=1

export POSTGRES_PORT="${POSTGRES_PORT:-5432}"
export RABBITMQ_PORT="${RABBITMQ_PORT:-5672}"
export RABBITMQ_MANAGEMENT_PORT="${RABBITMQ_MANAGEMENT_PORT:-15672}"
export TEST_DATABASE_URL="${TEST_DATABASE_URL:-postgres://outbox:outbox@localhost:${POSTGRES_PORT}/outbox_lab?sslmode=disable}"
export TEST_RABBITMQ_URL="${TEST_RABBITMQ_URL:-amqp://outbox:outbox@localhost:${RABBITMQ_PORT}/}"

if ! command -v go >/dev/null 2>&1; then
  for d in "${HOME}"/.local/go*/bin "${HOME}"/sdk/go*/bin /usr/local/go/bin; do
    if [[ -x "${d}/go" ]]; then
      export PATH="${d}:${PATH}"
      break
    fi
  done
fi
export GOTOOLCHAIN=local

run_go() {
  if command -v go >/dev/null 2>&1; then
    "$@"
  else
    docker run --rm --network host \
      -v "$PWD":/src -w /src \
      -v "${HOME}/go/pkg/mod:/go/pkg/mod" \
      -v "${HOME}/.cache/go-build:/tmp/gocache" \
      --user "$(id -u):$(id -g)" \
      -e GOCACHE=/tmp/gocache -e HOME=/tmp \
      -e TEST_DATABASE_URL -e TEST_RABBITMQ_URL \
      golang:1.23-alpine "$@"
  fi
}

if [[ "$LINT_ONLY" == "1" ]]; then
  test -z "$(run_go gofmt -l cmd internal)"
  run_go go vet ./...
  exit 0
fi

if command -v docker >/dev/null 2>&1; then
  # Integration tests share the compose database and broker; application
  # containers must not consume/produce events while tests truncate tables.
  docker compose stop api relay consumer mock-target >/dev/null 2>&1 || true
  docker compose up -d --wait postgres rabbitmq
fi

test -z "$(run_go gofmt -l cmd internal)"
run_go go vet ./...
run_go go test -race -count=1 ./...
