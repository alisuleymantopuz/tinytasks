package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

type Config struct {
	BatchSize    int
	PollInterval time.Duration
	MaxAttempts  int
}

type OutboxEvent struct {
	ID            int64
	AggregateType string
	AggregateID   string // UUID string
	Type          string
	Payload       []byte
	CreatedAt     time.Time
	Attempts      int
}

func fetchOutboxBatch(ctx context.Context, tx pgx.Tx, batchSize int) ([]OutboxEvent, error) {
	rows, err := tx.Query(ctx, `
		SELECT id, aggregate_type, aggregate_id::text, type, payload, created_at, attempts
		FROM outbox
		WHERE processed_at IS NULL
		  AND (next_attempt_at IS NULL OR next_attempt_at <= now())
		ORDER BY id
		FOR UPDATE SKIP LOCKED
		LIMIT $1
	`, batchSize)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []OutboxEvent
	for rows.Next() {
		var e OutboxEvent
		if err := rows.Scan(&e.ID, &e.AggregateType, &e.AggregateID, &e.Type, &e.Payload, &e.CreatedAt, &e.Attempts); err != nil {
			return nil, err
		}
		result = append(result, e)
	}
	return result, rows.Err()
}

func markOutboxProcessed(ctx context.Context, tx pgx.Tx, id int64) error {
	_, err := tx.Exec(ctx, `UPDATE outbox SET processed_at = now(), last_error = NULL WHERE id = $1`, id)
	return err
}

func markOutboxFailed(ctx context.Context, tx pgx.Tx, id int64, attempts int, errMsg string) error {
	// simple exponential backoff with cap: 1s, 2s, 4s, 8s, ... up to ~2m
	delay := time.Duration(1<<min(attempts, 7)) * time.Second
	_, err := tx.Exec(ctx, `
		UPDATE outbox
		SET attempts = attempts + 1,
		    next_attempt_at = now() + $1::interval,
		    last_error = $2
		WHERE id = $3
	`, fmt.Sprintf("%f seconds", delay.Seconds()), errMsg, id)
	return err
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func insertInbox(ctx context.Context, tx pgx.Tx, eventID int64) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO inbox (event_id, processed_at)
		VALUES ($1, now())
		ON CONFLICT (event_id) DO NOTHING
	`, eventID)
	return err
}

func isInInbox(ctx context.Context, tx pgx.Tx, eventID int64) (bool, error) {
	var exists bool
	err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM inbox WHERE event_id = $1)`, eventID).Scan(&exists)
	return exists, err
}

type TaskPayload struct {
	ID          string `json:"id"`
	Title       string `json:"title"`
	Description string `json:"description"`
	Status      string `json:"status"`
	// timestamps omitted
}

// applyTaskCreated simulates the consumer side-effect: write task_audit row.
func applyTaskCreated(ctx context.Context, tx pgx.Tx, eventID int64, payload []byte) error {
	var tp TaskPayload
	if err := json.Unmarshal(payload, &tp); err != nil {
		return err
	}

	// 1) audit
	if _, err := tx.Exec(ctx, `
        INSERT INTO task_audit (task_id, action, meta)
        VALUES ($1::uuid, 'created', $2::jsonb)
    `, tp.ID, payload); err != nil {
		return err
	}

	// 2) mark task as done (or whatever state you prefer)
	tag, err := tx.Exec(ctx, `
    UPDATE tasks SET status = 'done' WHERE id = $1::uuid
`, tp.ID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("no task updated for id=%s", tp.ID)
	}

	return nil
}

var ErrSkip = errors.New("skip event (already processed)")
