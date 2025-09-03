package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	_ "tinytasks/internal/docs"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	httpSwagger "github.com/swaggo/http-swagger"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

	"tinytasks/internal/db"
	"tinytasks/internal/httpx"
	"tinytasks/internal/metrics"
	"tinytasks/internal/tasks"
	"tinytasks/internal/telemetry"
)

// @title TinyTasks API
// @version 1.0
// @description Minimal Task API demonstrating Outbox + Idempotency + Worker/Consumer
// @host localhost:8080
// @BasePath /
func main() {
	// ---- tracing ----
	shutdown, err := telemetry.InitTracer("tinytasks-api")
	if err != nil {
		log.Fatalf("otel init: %v", err)
	}
	defer func() { _ = shutdown(context.Background()) }()

	// ---- db ----
	ctx := context.Background()
	pool, err := db.NewPool(ctx, "postgres://app:app@localhost:5432/app?sslmode=disable")
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()

	taskSvc := tasks.NewService(pool)
	idempo := httpx.NewIdempoRepo(pool)

	// ---- router ----
	r := chi.NewRouter()
	r.Use(middleware.RequestID)
	r.Use(middleware.Recoverer)
	r.Use(middleware.RealIP)
	r.Use(middleware.Logger)
	r.Get("/swagger/*", httpSwagger.WrapHandler)

	// health
	r.Get("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("ok"))
	})

	// metrics
	r.Handle("/metrics", metrics.Handler())

	// business routes (wrap with otelhttp for traces)
	b := chi.NewRouter()
	httpx.RegisterRoutes(b, taskSvc, idempo)
	r.Mount("/", otelhttp.NewHandler(b, "http-api"))

	// ---- server ----
	srv := &http.Server{
		Addr:    ":8080",
		Handler: r,
	}

	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("listen: %v", err)
		}
	}()
	log.Println("API started on :8080")

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	ctxShutDown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(ctxShutDown)
	log.Println("API stopped")
}
