package metrics

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var (
	reg = prometheus.NewRegistry()

	// Worker metrics
	OutboxProcessed = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "outbox_processed_total",
		Help: "Total outbox events successfully published to event_bus",
	})
	OutboxFailed = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "outbox_failed_total",
		Help: "Total outbox events failed to publish",
	})
	ConsumerProcessed = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "consumer_events_processed_total",
		Help: "Total events consumed and applied",
	})
	ConsumerSkipped = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "consumer_events_skipped_total",
		Help: "Total events skipped as duplicates (inbox hit)",
	})
	DispatcherBatchSeconds = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "dispatcher_batch_seconds",
		Help:    "Time spent processing one dispatcher batch",
		Buckets: prometheus.DefBuckets,
	})
	ConsumerBatchSeconds = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "consumer_batch_seconds",
		Help:    "Time spent processing one consumer batch",
		Buckets: prometheus.DefBuckets,
	})
)

func init() {
	// register all
	reg.MustRegister(OutboxProcessed, OutboxFailed, ConsumerProcessed, ConsumerSkipped,
		DispatcherBatchSeconds, ConsumerBatchSeconds,
	)

	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
}

// Handler returns /metrics HTTP handler for this registry.
func Handler() http.Handler {
	return promhttp.HandlerFor(reg, promhttp.HandlerOpts{})
}

// Register allows additional collectors (e.g., Go runtime metrics)
func Register(c prometheus.Collector) {
	reg.MustRegister(c)
}
