package worker

import (
	"context"
	"log"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Config for reconciler
type ReconcileCfg struct {
	Interval   time.Duration // how often to scan
	Age        time.Duration // consider tasks older than this
	BatchLimit int           // max rows per cycle
}

// RunReconciler periodically heals stuck tasks by ensuring an outbox path exists
// and is (re)publishable. It is SAFE (idempotent) and guarded by advisory lock
// to avoid concurrent runs.
func RunReconciler(ctx context.Context, pool *pgxpool.Pool, cfg ReconcileCfg) {
	log.Println("[reconciler] started")
	defer log.Println("[reconciler] stopped")

	t := time.NewTicker(cfg.Interval)
	defer t.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if err := runOnce(ctx, pool, cfg); err != nil {
				log.Printf("[reconciler] runOnce error: %v", err)
			}
		}
	}
}

func runOnce(ctx context.Context, pool *pgxpool.Pool, cfg ReconcileCfg) error {
	// advisory lock
	const lockKey int64 = 0x74696E797461736B
	var locked bool
	if err := pool.QueryRow(ctx, "SELECT pg_try_advisory_lock($1)", lockKey).Scan(&locked); err != nil {
		return err
	}
	if !locked {
		return nil
	}
	defer func() { _, _ = pool.Exec(ctx, "SELECT pg_advisory_unlock($1)", lockKey) }()

	cutoff := time.Now().Add(-cfg.Age)

	// ---------- tx1: A+B+C ----------
	tx1, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx1.Rollback(ctx)

	createdA, err := synthOutboxForOrphans(ctx, tx1, cutoff, cfg.BatchLimit)
	if err != nil {
		return err
	}

	updatedB, err := nudgeUnprocessedOutbox(ctx, tx1, cutoff, cfg.BatchLimit)
	if err != nil {
		return err
	}

	updatedC, err := republishProcessedOutbox(ctx, tx1, cutoff, cfg.BatchLimit)
	if err != nil {
		return err
	}

	if err := tx1.Commit(ctx); err != nil {
		return err
	}

	if createdA+updatedB+updatedC > 0 {
		log.Printf("[reconciler] A(created)=%d B(nudged)=%d C(republish)=%d", createdA, updatedB, updatedC)
	}

	// ---------- tx2: D (finalize with proof) ----------
	tx2, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx2.Rollback(ctx)

	updatedD, err := finalizeTasksWithProof(ctx, tx2, cutoff, cfg.BatchLimit)
	if err != nil {
		return err
	}

	if err := tx2.Commit(ctx); err != nil {
		return err
	}

	if createdA+updatedB+updatedC+updatedD > 0 {
		log.Printf("[reconciler] A=%d B=%d C=%d D(finalized)=%d",
			createdA, updatedB, updatedC, updatedD)
	}
	return nil
}

// A) tasks without any outbox -> create a synthetic TaskCreated
func synthOutboxForOrphans(ctx context.Context, tx pgx.Tx, cutoff time.Time, limit int) (int64, error) {
	cmdTag, err := tx.Exec(ctx, `
WITH candidates AS (
  SELECT t.id, t.title, t.description, t.status
  FROM tasks t
  LEFT JOIN outbox o ON o.aggregate_id = t.id
  WHERE (t.status = 'new' OR t.status = 'processing')
    AND t.created_at < $1
    AND o.id IS NULL
  ORDER BY t.created_at
  LIMIT $2
)
INSERT INTO outbox (aggregate_type, aggregate_id, type, payload)
SELECT 'Task', c.id, 'TaskCreated',
       jsonb_build_object(
         'id', c.id::text,
         'title', c.title,
         'description', c.description,
         'status', c.status
       )
FROM candidates c
ON CONFLICT DO NOTHING
`, cutoff, limit)
	return cmdTag.RowsAffected(), err
}

// B) outbox exists, not processed yet -> make it eligible now
func nudgeUnprocessedOutbox(ctx context.Context, tx pgx.Tx, cutoff time.Time, limit int) (int64, error) {
	cmdTag, err := tx.Exec(ctx, `
UPDATE outbox AS o
SET next_attempt_at = now(),
    last_error = NULL
FROM (
  SELECT o2.id
  FROM outbox o2
  JOIN tasks t ON t.id = o2.aggregate_id
  WHERE (t.status = 'new' OR t.status = 'processing')
    AND t.created_at < $1
    AND o2.processed_at IS NULL
  ORDER BY o2.id
  LIMIT $2
) sel
WHERE o.id = sel.id
`, cutoff, limit)
	return cmdTag.RowsAffected(), err
}

// C) outbox processed, but task still not updated -> republish by resetting processed_at
func republishProcessedOutbox(ctx context.Context, tx pgx.Tx, cutoff time.Time, limit int) (int64, error) {
	cmdTag, err := tx.Exec(ctx, `
UPDATE outbox AS o
SET processed_at   = NULL,
    next_attempt_at = now(),
    last_error      = NULL
FROM (
  SELECT o2.id
  FROM outbox o2
  JOIN tasks t ON t.id = o2.aggregate_id
  WHERE (t.status = 'new' OR t.status = 'processing')
    AND t.created_at < $1
    AND o2.processed_at IS NOT NULL
  ORDER BY o2.id
  LIMIT $2
) sel
WHERE o.id = sel.id
`, cutoff, limit)
	return cmdTag.RowsAffected(), err
}

// D) If we already have proof of processing (inbox or audit),
// but task is still not done, finalize it safely.
func finalizeTasksWithProof(ctx context.Context, tx pgx.Tx, cutoff time.Time, limit int) (int64, error) {
	cmdTag, err := tx.Exec(ctx, `
UPDATE tasks AS t
SET status = 'done',
    updated_at = now()
FROM (
  SELECT t2.id
  FROM tasks t2
  LEFT JOIN outbox o ON o.aggregate_id = t2.id
  LEFT JOIN inbox  i ON i.event_id    = o.id
  LEFT JOIN LATERAL (
     SELECT 1 FROM task_audit ta WHERE ta.task_id = t2.id LIMIT 1
  ) aud(x) ON TRUE
  WHERE (t2.status = 'new' OR t2.status = 'processing')
    AND t2.created_at < $1
    AND (i.event_id IS NOT NULL OR aud.x IS NOT NULL)  -- proof exists
  ORDER BY t2.created_at
  LIMIT $2
) sel
WHERE t.id = sel.id
`, cutoff, limit)
	return cmdTag.RowsAffected(), err
}
