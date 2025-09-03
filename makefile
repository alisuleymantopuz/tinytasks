.PHONY: run-api run-worker migrate-up migrate-down migrate-force db-up db-down

# default database url
DB_URL=postgres://app:app@localhost:5432/app?sslmode=disable

## Start API server
run-api:
	go run ./cmd/api

## Start Worker
run-worker:
	go run ./cmd/worker

## Run migrations up
migrate-up:
	migrate -path ./migrations -database "$(DB_URL)" up

## Rollback last migration
migrate-down:
	migrate -path ./migrations -database "$(DB_URL)" down 1

## Force set migration version (use with caution!)
migrate-force:
	migrate -path ./migrations -database "$(DB_URL)" force 1

## Start docker-compose (db + adminer + swagger)
db-up:
	cd deploy && docker compose up -d

## Stop docker-compose
db-down:
	cd deploy && docker compose down

run-all:
	@echo "Starting API (:8080) and Worker (:9090 metrics)…"
	@$(MAKE) -j2 run-api run-worker