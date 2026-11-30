COMPOSE ?= docker compose
PROFILE_APPS ?= --profile apps

ifneq (,$(wildcard .env))
include .env
export
endif

LOAD_URL ?= http://localhost:8080
LOAD_N ?= 1000
LOAD_C ?= 50

.PHONY: help env up up-apps stop down logs ps migrate test load

help:
	@echo "make env       — create .env from .env.example"
	@echo "make up        — start Postgres and Redis"
	@echo "make up-apps   — start infra + legacy API, Celery worker, ingest-go, shadow-proxy"
	@echo "make stop      — stop containers (keep volumes)"
	@echo "make down      — stop and remove containers"
	@echo "make logs      — follow compose logs"
	@echo "make ps        — list running services"
	@echo "make migrate   — re-apply SQL from migrations/ to ingest DB"
	@echo "make test      — run Go/Python tests if modules exist"
	@echo "make load      — HTTP load test against LOAD_URL"

env:
	@test -f .env || cp .env.example .env
	@echo ".env is ready"

up: env
	$(COMPOSE) up -d

up-apps: env
	$(COMPOSE) $(PROFILE_APPS) up -d --build

stop:
	$(COMPOSE) $(PROFILE_APPS) stop

down:
	$(COMPOSE) $(PROFILE_APPS) down

logs:
	$(COMPOSE) $(PROFILE_APPS) logs -f --tail=200

ps:
	$(COMPOSE) $(PROFILE_APPS) ps

migrate: up
	@$(COMPOSE) exec -T postgres-go sh -c '\
		if ls /docker-entrypoint-initdb.d/*.sql >/dev/null 2>&1; then \
			for f in /docker-entrypoint-initdb.d/*.sql; do \
				echo "Applying $$f"; \
				psql -U "$$POSTGRES_USER" -d "$$POSTGRES_DB" -v ON_ERROR_STOP=1 -f "$$f"; \
			done; \
		else \
			echo "No *.sql files in migrations/"; \
		fi'

test:
	@ran=0; \
	if [ -f ingest-go/go.mod ]; then echo "==> ingest-go"; (cd ingest-go && go test ./...); ran=1; fi; \
	if [ -f shadow-proxy/go.mod ]; then echo "==> shadow-proxy"; (cd shadow-proxy && go test ./...); ran=1; fi; \
	if [ -f analytics/pyproject.toml ] || [ -f analytics/requirements.txt ]; then echo "==> analytics"; (cd analytics && python -m pytest); ran=1; fi; \
	if [ -f legacy/requirements.txt ] || [ -f legacy/pyproject.toml ]; then echo "==> legacy"; (cd legacy && python -m pytest); ran=1; fi; \
	if [ "$$ran" = "0" ]; then echo "No testable modules yet"; fi

load:
	docker run --rm --add-host=host.docker.internal:host-gateway williamyeh/hey \
		-n $(LOAD_N) -c $(LOAD_C) \
		$(subst localhost,host.docker.internal,$(LOAD_URL))
