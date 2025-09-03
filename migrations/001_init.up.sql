-- Minimal schema for Task Manager + Outbox + Event Bus + Consumer (Audit)
-- Run with: migrate -path migrations -database "postgres://app:app@localhost:5432/app?sslmode=disable" up

CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

-- 1) Core domain: tasks
CREATE TABLE IF NOT EXISTS tasks (
  id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
  title TEXT NOT NULL,
  description TEXT NOT NULL DEFAULT '',
  status TEXT NOT NULL DEFAULT 'new', -- new|done
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Keep updated_at fresh
CREATE OR REPLACE FUNCTION set_updated_at()
RETURNS TRIGGER AS $$
BEGIN
  NEW.updated_at = now();
  RETURN NEW;
END; $$ LANGUAGE plpgsql;
DROP TRIGGER IF EXISTS trg_tasks_updated ON tasks;
CREATE TRIGGER trg_tasks_updated
BEFORE UPDATE ON tasks
FOR EACH ROW EXECUTE FUNCTION set_updated_at();

-- 2) Idempotency store (for POST /tasks)
CREATE TABLE IF NOT EXISTS idempotency_keys (
  key TEXT PRIMARY KEY,
  request_hash TEXT NOT NULL,
  response_code INT NOT NULL,
  response_body JSONB NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_idempo_request_hash ON idempotency_keys (request_hash);

-- 3) Outbox (append within the same TX as the aggregate write)
CREATE TABLE IF NOT EXISTS outbox (
  id BIGSERIAL PRIMARY KEY,
  aggregate_type TEXT NOT NULL,
  aggregate_id UUID NOT NULL,
  type TEXT NOT NULL,
  payload JSONB NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  processed_at TIMESTAMPTZ NULL,
  attempts INT NOT NULL DEFAULT 0,
  next_attempt_at TIMESTAMPTZ NULL,
  last_error TEXT NULL
);
CREATE INDEX IF NOT EXISTS idx_outbox_pending ON outbox (processed_at, next_attempt_at);

-- 4) Inbox / processed events (for idempotent consumption)
CREATE TABLE IF NOT EXISTS inbox (
  event_id BIGINT PRIMARY KEY,
  processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- 5) Consumer output: simple audit trail for created tasks
CREATE TABLE IF NOT EXISTS task_audit (
  id BIGSERIAL PRIMARY KEY,
  task_id UUID NOT NULL,
  action TEXT NOT NULL, -- e.g., created, updated, done
  meta JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_task_audit_task_id ON task_audit (task_id);