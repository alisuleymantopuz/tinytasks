package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"tinytasks/internal/bus"
	"tinytasks/internal/db"
	"tinytasks/internal/metrics"
	"tinytasks/internal/telemetry"
	"tinytasks/internal/worker"
)

func main() {
	ctx := context.Background()

	shutdown, err := telemetry.InitTracer("tinytasks-worker")
	if err != nil {
		log.Fatalf("otel init: %v", err)
	}
	defer func() { _ = shutdown(context.Background()) }()

	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		dsn = "postgres://app:app@localhost:5432/app?sslmode=disable"
	}
	pool, err := db.NewPool(ctx, dsn)
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()

	// rabbit
	rURL := os.Getenv("RABBIT_URL")
	if rURL == "" {
		rURL = "amqp://app:app@localhost:5672/"
	}
	rmq, err := bus.NewRabbit(bus.RabbitConfig{
		URL:           rURL,
		Exchange:      "tasks",
		ExchangeType:  "topic",
		RoutingKey:    "task.created",
		Queue:         "task_created_q",
		PrefetchCount: 50,
	})
	if err != nil {
		log.Fatalf("rabbit init: %v", err)
	}
	defer rmq.Close()

	// metrics http server for worker
	go func() {
		log.Println("worker metrics on :9090/metrics")
		_ = http.ListenAndServe(":9090", metrics.Handler())
	}()

	log.Println("worker starting…")
	var wg sync.WaitGroup
	ctx, cancel := context.WithCancel(ctx)

	// Dispatcher: outbox -> Rabbit
	wg.Add(1)
	go func() {
		defer wg.Done()
		worker.RunDispatcherRabbit(ctx, pool, rmq, worker.Config{
			BatchSize:    50,
			PollInterval: 2 * time.Second,
			MaxAttempts:  8,
		})
	}()

	// Consumer: Rabbit -> audit + status=done
	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := worker.RunRabbitConsumer(ctx, pool, rmq); err != nil {
			log.Printf("rabbit consumer ended: %v", err)
		}
	}()

	// Reconciler: heal stuck tasks
	wg.Add(1)
	go func() {
		defer wg.Done()
		worker.RunReconciler(ctx, pool, worker.ReconcileCfg{
			Interval:   30 * time.Second, // how often to scan
			Age:        2 * time.Minute,  // older than this qualifies
			BatchLimit: 200,              // up to N rows per pass
		})
	}()

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig
	cancel()
	wg.Wait()
	log.Println("worker stopped.")
}
