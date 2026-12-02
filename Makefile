BACKEND_DIR := backend
FRONTEND_DIR := frontend

.PHONY: install dev-backend dev-frontend test lint build docker-up docker-down docker-config

install:
	cd $(BACKEND_DIR) && uv sync --locked
	cd $(FRONTEND_DIR) && npm ci

dev-backend:
	cd $(BACKEND_DIR) && uv run uvicorn app.main:app --reload --host 127.0.0.1 --port 8000

dev-frontend:
	cd $(FRONTEND_DIR) && npm run dev

test:
	cd $(BACKEND_DIR) && uv run pytest
	cd $(FRONTEND_DIR) && npm test

lint:
	cd $(BACKEND_DIR) && uv run ruff check app tests && uv run ruff format --check app tests
	cd $(FRONTEND_DIR) && npm run lint && npm run format:check

build:
	cd $(FRONTEND_DIR) && npm run build

docker-up:
	docker compose --env-file /mnt/jogos/AI/.env up --build -d

docker-down:
	docker compose --env-file /mnt/jogos/AI/.env down

docker-config:
	docker compose --env-file .env.example config
