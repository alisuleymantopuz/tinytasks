package worker

import (
	"context"
	"log"
	"strconv"
	"time"

	"tinytasks/internal/bus"
	"tinytasks/internal/metrics"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
)

var tracer = otel.Tracer("tinytasks/worker")

// RunDispatcherRabbit moves outbox -> RabbitMQ
func RunDispatcherRabbit(ctx context.Context, pool *pgxpool.Pool, rmq *bus.Rabbit, cfg Config) {
	log.Println("[dispatcher] started (rabbit)")
	defer log.Println("[dispatcher] stopped")

	ticker := time.NewTicker(cfg.PollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			start := time.Now()
			ctxSpan, span := tracer.Start(ctx, "dispatcher_batch")
			func() {
				defer span.End()

				tx, err := pool.Begin(ctxSpan)
				if err != nil {
					log.Printf("[dispatcher] begin tx: %v", err)
					return
				}
				defer tx.Rollback(ctxSpan)

				batch, err := fetchOutboxBatch(ctxSpan, tx, cfg.BatchSize)
				if err != nil {
					log.Printf("[dispatcher] fetch batch: %v", err)
					return
				}
				if len(batch) == 0 {
					return
				}

				for _, evt := range batch {
					// publish to Rabbit
					if err := rmq.Publish(ctxSpan, evt.ID, evt.Payload); err != nil {
						log.Printf("[dispatcher] publish rabbit id=%d: %v", evt.ID, err)
						_ = markOutboxFailed(ctxSpan, tx, evt.ID, evt.Attempts+1, err.Error())
						metrics.OutboxFailed.Inc()
						continue
					}
					if err := markOutboxProcessed(ctxSpan, tx, evt.ID); err != nil {
						log.Printf("[dispatcher] mark processed id=%d: %v", evt.ID, err)
						_ = markOutboxFailed(ctxSpan, tx, evt.ID, evt.Attempts+1, err.Error())
						metrics.OutboxFailed.Inc()
						continue
					}
					metrics.OutboxProcessed.Inc()
				}

				if err := tx.Commit(ctxSpan); err != nil {
					log.Printf("[dispatcher] commit: %v", err)
				}
			}()
			metrics.DispatcherBatchSeconds.Observe(time.Since(start).Seconds())
		}
	}
}

// RunRabbitConsumer consumes from Rabbit, applies side effects idempotently.
func RunRabbitConsumer(ctx context.Context, pool *pgxpool.Pool, rmq *bus.Rabbit) error {
	log.Println("[consumer] started (rabbit)")
	defer log.Println("[consumer] stopped")

	deliveries, err := rmq.Consume()
	if err != nil {
		return err
	}

	for {
		select {
		case <-ctx.Done():
			return nil
		case d, ok := <-deliveries:
			if !ok {
				return nil
			}

			outboxID, _ := strconv.ParseInt(d.MessageId, 10, 64) // best effort; used for inbox idempotency
			// process inside DB tx
			func() {
				ctxSpan, span := tracer.Start(ctx, "consumer_msg")
				defer span.End()

				tx, err := pool.Begin(ctxSpan)
				if err != nil {
					log.Printf("[consumer] begin tx: %v", err)
					_ = d.Nack(false, true) // requeue
					return
				}
				defer tx.Rollback(ctxSpan)

				// idempotent check (inbox by outboxID)
				if outboxID > 0 {
					exists, err := isInInbox(ctxSpan, tx, outboxID)
					if err != nil {
						log.Printf("[consumer] inbox check id=%d: %v", outboxID, err)
						_ = d.Nack(false, true)
						return
					}
					if exists {
						metrics.ConsumerSkipped.Inc()
						_ = d.Ack(false)
						return
					}
				}

				// apply business effect
				if err := applyTaskCreated(ctxSpan, tx, outboxID, d.Body); err != nil {
					log.Printf("[consumer] apply TaskCreated id=%d: %v", outboxID, err)
					_ = d.Nack(false, false) // send to DLQ if configured
					return
				}

				// inbox record (only if we have outboxID)
				if outboxID > 0 {
					if err := insertInbox(ctxSpan, tx, outboxID); err != nil {
						log.Printf("[consumer] insert inbox id=%d: %v", outboxID, err)
						_ = d.Nack(false, true)
						return
					}
				}

				if err := tx.Commit(ctxSpan); err != nil {
					log.Printf("[consumer] commit: %v", err)
					_ = d.Nack(false, true)
					return
				}

				metrics.ConsumerProcessed.Inc()
				_ = d.Ack(false)
			}()
		}
	}
}
