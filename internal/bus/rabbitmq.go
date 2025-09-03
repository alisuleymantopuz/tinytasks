package bus

import (
	"context"
	"fmt"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// Rabbit settings (could come from env/config)
type RabbitConfig struct {
	URL           string // amqp://app:app@localhost:5672/
	Exchange      string // "tasks"
	ExchangeType  string // "topic"
	RoutingKey    string // "task.created"
	Queue         string // "task_created_q"
	PrefetchCount int    // e.g., 50
}

type Rabbit struct {
	cfg  RabbitConfig
	conn *amqp.Connection
	ch   *amqp.Channel
}

func NewRabbit(cfg RabbitConfig) (*Rabbit, error) {
	conn, err := amqp.Dial(cfg.URL)
	if err != nil {
		return nil, err
	}
	ch, err := conn.Channel()
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	r := &Rabbit{cfg: cfg, conn: conn, ch: ch}

	// declare topology (idempotent)
	if err := ch.ExchangeDeclare(cfg.Exchange, cfg.ExchangeType, true, false, false, false, nil); err != nil {
		r.Close()
		return nil, fmt.Errorf("exchange declare: %w", err)
	}
	if _, err := ch.QueueDeclare(cfg.Queue, true, false, false, false, nil); err != nil {
		r.Close()
		return nil, fmt.Errorf("queue declare: %w", err)
	}
	if err := ch.QueueBind(cfg.Queue, cfg.RoutingKey, cfg.Exchange, false, nil); err != nil {
		r.Close()
		return nil, fmt.Errorf("queue bind: %w", err)
	}
	if err := ch.Qos(cfg.PrefetchCount, 0, false); err != nil {
		r.Close()
		return nil, fmt.Errorf("qos: %w", err)
	}
	return r, nil
}

func (r *Rabbit) Close() {
	if r.ch != nil {
		_ = r.ch.Close()
	}
	if r.conn != nil {
		_ = r.conn.Close()
	}
}

// Publish persistent message. We set MessageId to outbox id (string) for observability.
func (r *Rabbit) Publish(ctx context.Context, outboxID int64, body []byte) error {
	msg := amqp.Publishing{
		ContentType:  "application/json",
		DeliveryMode: amqp.Persistent, // durable
		Timestamp:    time.Now(),
		MessageId:    fmt.Sprintf("%d", outboxID),
		Body:         body,
	}
	return r.ch.PublishWithContext(ctx, r.cfg.Exchange, r.cfg.RoutingKey, false, false, msg)
}

// Consume starts a delivery channel (caller should range over it).
func (r *Rabbit) Consume() (<-chan amqp.Delivery, error) {
	return r.ch.Consume(r.cfg.Queue, "", false, false, false, false, nil)
}
