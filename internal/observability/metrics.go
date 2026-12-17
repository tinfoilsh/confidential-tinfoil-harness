// Package observability exports aggregate service health without caller or chat data.
package observability

import (
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

const (
	namespace = "harness"
	completed = "completed"
	canceled  = "canceled"
	failed    = "failed"
)

var durationBuckets = []float64{0.005, 0.025, 0.1, 0.5, 1, 5, 15, 30, 60, 120, 300, 600, 1800, 3600}

// legacyKeyProbeRowBuckets reach the most rows a check of a key against an
// account's rows from before the key registry tries.
var legacyKeyProbeRowBuckets = []float64{1, 10, 100, 250, 500, 1000}

type Metrics struct {
	registry *prometheus.Registry
	requests *prometheus.CounterVec
	duration *prometheus.HistogramVec
	inFlight *prometheus.GaugeVec
	admitted prometheus.Counter
	runs     *prometheus.HistogramVec
	probes   *prometheus.HistogramVec
}

// New owns an independent registry. snapshot reads only aggregate run counts.
func New(snapshot func() (active, queued, held int)) *Metrics {
	m := &Metrics{
		registry: prometheus.NewRegistry(),
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: namespace, Name: "http_requests_total", Help: "Completed HTTP handlers by registered route, method and response status; streaming errors are counted separately in run outcomes."}, []string{"route", "method", "code"}),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{Namespace: namespace, Name: "http_request_duration_seconds", Help: "Time until an HTTP handler returns, including the lifetime of streaming responses.", Buckets: durationBuckets}, []string{"route", "method"}),
		inFlight: prometheus.NewGaugeVec(prometheus.GaugeOpts{Namespace: namespace, Name: "http_requests_in_flight", Help: "HTTP handlers currently serving a registered application route."}, []string{"route"}),
		admitted: prometheus.NewCounter(prometheus.CounterOpts{Namespace: namespace, Name: "runs_admitted_total", Help: "Unique admitted turns, including turns waiting in a chat's queue."}),
		runs:     prometheus.NewHistogramVec(prometheus.HistogramOpts{Namespace: namespace, Name: "run_duration_seconds", Help: "Admitted turns ending by outcome, timed from admission through queueing, generation and persistence.", Buckets: durationBuckets}, []string{"outcome"}),
		probes:   prometheus.NewHistogramVec(prometheus.HistogramOpts{Namespace: namespace, Name: "legacy_key_probe_rows", Help: "Checks that a key registered over rows from before the key registry opens one, by how each ended and the scope it ended in, observed as the rows tried.", Buckets: legacyKeyProbeRowBuckets}, []string{"outcome", "scope"}),
	}
	m.registry.MustRegister(m.requests, m.duration, m.inFlight, m.admitted, m.runs, m.probes, collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	for _, outcome := range []string{completed, canceled, failed} {
		m.runs.WithLabelValues(outcome)
	}
	m.registry.MustRegister(
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{Namespace: namespace, Name: "runs_active", Help: "Turns occupying a chat's running slot, including startup and persistence."}, func() float64 { active, _, _ := snapshot(); return float64(active) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{Namespace: namespace, Name: "runs_queued", Help: "Turns waiting behind an active turn."}, func() float64 { _, queued, _ := snapshot(); return float64(queued) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{Namespace: namespace, Name: "runs_retained", Help: "Finished device-chat replies retained for clients to collect."}, func() float64 { _, _, held := snapshot(); return float64(held) }),
	)
	return m
}

// Instrument uses the registered pattern, never a caller-supplied URL or header.
// promhttp preserves the response writer's streaming interfaces.
func (m *Metrics) Instrument(pattern string, next http.HandlerFunc) http.HandlerFunc {
	labels := prometheus.Labels{"route": pattern}
	return promhttp.InstrumentHandlerInFlight(m.inFlight.With(labels),
		promhttp.InstrumentHandlerCounter(m.requests.MustCurryWith(labels),
			promhttp.InstrumentHandlerDuration(m.duration.MustCurryWith(labels), next))).ServeHTTP
}

// ServeHTTP is reached through the shim's authenticated /metrics endpoint.
func (m *Metrics) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{}).ServeHTTP(w, r)
}

func (m *Metrics) AdmitRun() {
	if m != nil {
		m.admitted.Inc()
	}
}

func (m *Metrics) FinishRun(admittedAt time.Time, wasCanceled, wasFailed bool) {
	if m == nil {
		return
	}
	outcome := completed
	if wasCanceled {
		outcome = canceled
	} else if wasFailed {
		outcome = failed
	}
	m.runs.WithLabelValues(outcome).Observe(time.Since(admittedAt).Seconds())
}

// ObserveLegacyKeyProbe counts a check of a key against an account's rows
// from before the key registry: how it ended, the scope it ended in, and
// the rows it tried.
func (m *Metrics) ObserveLegacyKeyProbe(outcome, scope string, rows int) {
	if m != nil {
		m.probes.WithLabelValues(outcome, scope).Observe(float64(rows))
	}
}
