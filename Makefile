GO ?= go
COMPOSE ?= docker compose

.PHONY: up down clean logs ps build test lint fmt demo migrate

up:
	$(COMPOSE) up -d --build

down:
	$(COMPOSE) down

clean:
	$(COMPOSE) down -v --remove-orphans

logs:
	$(COMPOSE) logs -f api relay consumer mock-target

ps:
	$(COMPOSE) ps

build:
	$(COMPOSE) build

migrate:
	$(COMPOSE) run --rm migrate

test:
	bash scripts/test.sh

lint:
	bash scripts/test.sh --lint-only

fmt:
	gofmt -w cmd internal

demo:
	bash scripts/demo.sh
