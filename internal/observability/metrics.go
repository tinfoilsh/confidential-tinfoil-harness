// Package observability exports aggregate service health without caller or chat data.
package observability

import (
	"net/http"
	"regexp"
	"slices"
	"strings"
	"sync"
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
	// A voice session ends served when the voice harness took it up and
	// unused when it never did, and a spoken reply the voice harness left
	// before its end is stopped.
	served  = "served"
	unused  = "unused"
	stopped = "stopped"
	// A client that names no app counts as unnamed, and an app or a version
	// the harness does not count apart as other.
	unnamed = "none"
	other   = "other"
	// MaxAppVersions bounds the versions counted apart for one app, the ones
	// seen last, and maxAppVersionLength the length of one: what a caller
	// sends becomes a label only from a bounded set.
	MaxAppVersions      = 64
	maxAppVersionLength = 32
)

const (
	bunkerConnect   = "bunker_connect"
	bunkerCommand   = "bunker_first_command"
	bunkerChat      = "chat"
	bunkerResearch  = "research"
	BunkerConnected = "connected"
	BunkerRecovered = "recovered"
	BunkerStarting  = "starting"
	BunkerDenied    = "denied"
	BunkerFailed    = failed
	BunkerCanceled  = canceled
)

var bunkerOutcomes = []string{BunkerConnected, BunkerRecovered, BunkerStarting, BunkerDenied, BunkerFailed, BunkerCanceled}
var bunkerDurationBuckets = []float64{0.1, 0.5, 1, 2, 5, 10, 15, 20, 25, 30, 35, 40, 45, 50, 55, 60, 75, 90, 120, 300, 600}
var bunkerTaskSeconds = []float64{1, 5, 10, 15, 30, 45, 60, 90, 120, 180, 300, 450, 600, 900, 1200, 1500, 1800, 2700, 3600, 5400, 7200}
var bunkerTaskSteps = []float64{1, 2, 3, 4, 5, 7, 10, 15, 20, 25, 30, 40, 50, 75, 100, 150, 200}

// apps are the chat apps whose sessions are counted apart.
var apps = []string{"web", "extension", "ios", "android"}

// appVersion is a version as the chat apps number theirs: up to four numbers
// between dots, and what a prerelease or a build adds.
var appVersion = regexp.MustCompile(`^[0-9]+(\.[0-9]+){0,3}([-+][0-9A-Za-z.-]+)?$`)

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
	sessions *prometheus.CounterVec
	catalogs *prometheus.CounterVec
	writes   *prometheus.CounterVec

	connections  *prometheus.HistogramVec
	firstCommand prometheus.Histogram
	taskDuration *prometheus.HistogramVec
	taskSteps    *prometheus.HistogramVec

	// ended and spoken count voice sessions that are over and spoken
	// replies, by how each ended.
	ended  *prometheus.CounterVec
	spoken *prometheus.CounterVec

	// Forward, when set in an isolated worker process, reports anonymous metric
	// events to the front process's registry.
	Forward func(Event)

	mu sync.Mutex
	// versions holds the versions counted apart for each app, the one seen
	// last at the end.
	versions map[string][]string
}

// Event is an anonymous metric observation reported by a worker process. It
// carries no caller, thread, run or chat text identifiers.
type Event struct {
	Kind        string           `json:"kind"`
	Seconds     float64          `json:"seconds,omitempty"`
	WasCanceled bool             `json:"wasCanceled,omitempty"`
	WasFailed   bool             `json:"wasFailed,omitempty"`
	BunkerSteps int              `json:"bunkerSteps,omitempty"`
	Research    bool             `json:"research,omitempty"`
	Taken       bool             `json:"taken,omitempty"`
	Sent        bool             `json:"sent,omitempty"`
	Outcome     string           `json:"outcome,omitempty"`
	Scope       string           `json:"scope,omitempty"`
	Rows        int              `json:"rows,omitempty"`
	Catalog     *DocumentCatalog `json:"catalog,omitempty"`
}

// Apply records an anonymous worker metric event in this registry.
func (m *Metrics) Apply(e Event) {
	if m == nil {
		return
	}
	switch e.Kind {
	case documentCatalog:
		if e.Catalog != nil {
			m.recordCatalog(*e.Catalog)
		}
	case documentWrite:
		if validDocumentWrite(e.Scope, e.Outcome) {
			m.writes.WithLabelValues(e.Scope, e.Outcome).Inc()
		}
	case bunkerConnect:
		if slices.Contains(bunkerOutcomes, e.Outcome) {
			m.connections.WithLabelValues(e.Outcome).Observe(e.Seconds)
		}
	case bunkerCommand:
		m.firstCommand.Observe(e.Seconds)
	case "admit_run":
		m.admitted.Inc()
	case "finish_run":
		outcome := completed
		if e.WasCanceled {
			outcome = canceled
		} else if e.WasFailed {
			outcome = failed
		}
		m.runs.WithLabelValues(outcome).Observe(e.Seconds)
		if e.BunkerSteps > 0 {
			mode := bunkerChat
			if e.Research {
				mode = bunkerResearch
			}
			m.taskDuration.WithLabelValues(mode, outcome).Observe(e.Seconds)
			m.taskSteps.WithLabelValues(mode, outcome).Observe(float64(e.BunkerSteps))
		}
	case "end_voice_session":
		outcome := unused
		if e.Taken {
			outcome = served
		}
		m.ended.WithLabelValues(outcome).Inc()
	case "finish_voice_reply":
		outcome := completed
		if !e.Sent {
			outcome = stopped
		} else if e.WasFailed {
			outcome = failed
		}
		m.spoken.WithLabelValues(outcome).Inc()
	case "legacy_key_probe":
		if validLegacyProbeOutcome(e.Outcome) && validLegacyProbeScope(e.Scope) {
			m.probes.WithLabelValues(e.Outcome, e.Scope).Observe(float64(e.Rows))
		}
	}
}

func validLegacyProbeOutcome(outcome string) bool {
	switch outcome {
	case "opened", "opens_none", "time_limit", "incomplete":
		return true
	default:
		return false
	}
}

func validLegacyProbeScope(scope string) bool {
	switch scope {
	case "profile", "chat", "project", "project_document", "connector":
		return true
	default:
		return false
	}
}

// New owns an independent registry. snapshot reads only aggregate run counts,
// and voiceSessions how many voice sessions are open.
func New(snapshot func() (active, queued, held int), voiceSessions func() int) *Metrics {
	m := &Metrics{
		registry: prometheus.NewRegistry(),
		connections: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: namespace, Name: "bunker_connect_duration_seconds", Buckets: bunkerDurationBuckets,
			Help: "Time to open a Bunker session for a run, including startup, verification and workspace unlock. Recovered means a prior connection attempt failed in this run.",
		}, []string{"outcome"}),
		firstCommand: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: namespace, Name: "bunker_first_command_duration_seconds", Buckets: bunkerDurationBuckets,
			Help: "Time from turn admission to its first Bunker command returning exit code zero, including queueing and inference.",
		}),
		taskDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: namespace, Name: "bunker_task_duration_seconds", Buckets: bunkerTaskSeconds,
			Help: "Time from admission through persistence for turns that invoked a Bunker tool, including queueing and inference.",
		}, []string{"mode", "outcome"}),
		taskSteps: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: namespace, Name: "bunker_task_steps", Buckets: bunkerTaskSteps,
			Help: "Top-level Bunker tool calls per turn that invoked one, including unsuccessful attempts.",
		}, []string{"mode", "outcome"}),
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: namespace, Name: "http_requests_total", Help: "Completed HTTP handlers by registered route, method and response status; streaming errors are counted separately in run outcomes."}, []string{"route", "method", "code"}),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{Namespace: namespace, Name: "http_request_duration_seconds", Help: "Time until an HTTP handler returns, including the lifetime of streaming responses.", Buckets: durationBuckets}, []string{"route", "method"}),
		inFlight: prometheus.NewGaugeVec(prometheus.GaugeOpts{Namespace: namespace, Name: "http_requests_in_flight", Help: "HTTP handlers currently serving a registered application route."}, []string{"route"}),
		admitted: prometheus.NewCounter(prometheus.CounterOpts{Namespace: namespace, Name: "runs_admitted_total", Help: "Unique admitted turns, including turns waiting in a chat's queue."}),
		runs:     prometheus.NewHistogramVec(prometheus.HistogramOpts{Namespace: namespace, Name: "run_duration_seconds", Help: "Admitted turns ending by outcome, timed from admission through queueing, generation and persistence.", Buckets: durationBuckets}, []string{"outcome"}),
		probes:   prometheus.NewHistogramVec(prometheus.HistogramOpts{Namespace: namespace, Name: "legacy_key_probe_rows", Help: "Checks that a key registered over rows from before the key registry opens one, by how each ended and the scope it ended in, observed as the rows tried.", Buckets: legacyKeyProbeRowBuckets}, []string{"outcome", "scope"}),
		sessions: prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: namespace, Name: "sessions_total", Help: "Sessions opened, by the chat app that opened them and its version as the app names them, for the versions of an app seen last; none for a client that names no app, other for an app that is none of the chat apps or a version that does not read as one."}, []string{"app", "version"}),
		ended:    prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: namespace, Name: "voice_sessions_ended_total", Help: "Voice sessions that are over: served when the voice harness took them up, unused when it never did."}, []string{"outcome"}),
		spoken:   prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: namespace, Name: "voice_replies_total", Help: "Spoken replies the harness started, by how they ended: completed, stopped when the voice harness left them, or failed."}, []string{"outcome"}),
		versions: map[string][]string{},
	}
	m.registry.MustRegister(m.requests, m.duration, m.inFlight, m.admitted, m.runs, m.probes, m.sessions, collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	for _, outcome := range []string{completed, canceled, failed} {
		m.runs.WithLabelValues(outcome)
		for _, mode := range []string{bunkerChat, bunkerResearch} {
			m.taskDuration.WithLabelValues(mode, outcome)
			m.taskSteps.WithLabelValues(mode, outcome)
		}
	}
	m.registry.MustRegister(m.ended, m.spoken)
	m.registry.MustRegister(m.connections, m.firstCommand, m.taskDuration, m.taskSteps)
	m.registerDocumentMetrics()
	for _, outcome := range bunkerOutcomes {
		m.connections.WithLabelValues(outcome)
	}
	for _, outcome := range []string{served, unused} {
		m.ended.WithLabelValues(outcome)
	}
	for _, outcome := range []string{completed, stopped, failed} {
		m.spoken.WithLabelValues(outcome)
	}
	m.registry.MustRegister(
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{Namespace: namespace, Name: "runs_active", Help: "Turns occupying a chat's running slot, including startup and persistence."}, func() float64 { active, _, _ := snapshot(); return float64(active) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{Namespace: namespace, Name: "runs_queued", Help: "Turns waiting behind an active turn."}, func() float64 { _, queued, _ := snapshot(); return float64(queued) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{Namespace: namespace, Name: "runs_retained", Help: "Finished device-chat replies retained for clients to collect."}, func() float64 { _, _, held := snapshot(); return float64(held) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{Namespace: namespace, Name: "voice_sessions", Help: "Voice sessions that are open: opened and not yet over."}, func() float64 { return float64(voiceSessions()) }),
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

// OpenSession counts a session by the app that opened it, which named
// itself as name/version.
func (m *Metrics) OpenSession(named string) {
	if m == nil {
		return
	}
	app, version := appLabels(named)
	m.mu.Lock()
	defer m.mu.Unlock()
	if version != unnamed && version != other {
		m.keep(app, version)
	}
	m.sessions.WithLabelValues(app, version).Inc()
}

// appLabels are the labels a session of the app named counts under.
func appLabels(named string) (app, version string) {
	if named == "" {
		return unnamed, unnamed
	}
	app, version, _ = strings.Cut(named, "/")
	if !slices.Contains(apps, app) {
		return other, other
	}
	if len(version) > maxAppVersionLength || !appVersion.MatchString(version) {
		return app, other
	}
	return app, version
}

// keep notes version as the one of app seen last. An app that already has
// as many versions counted apart as it may loses the one seen longest ago,
// with its count: versions nobody runs any more, or that nobody ever ran,
// give way to the ones in use. m.mu is held.
func (m *Metrics) keep(app, version string) {
	kept := m.versions[app]
	if at := slices.Index(kept, version); at >= 0 {
		kept = slices.Delete(kept, at, at+1)
	} else if len(kept) == MaxAppVersions {
		m.sessions.DeleteLabelValues(app, kept[0])
		kept = slices.Delete(kept, 0, 1)
	}
	m.versions[app] = append(kept, version)
}

func (m *Metrics) BunkerConnection(start time.Time, outcome string) {
	m.observe(Event{Kind: bunkerConnect, Seconds: time.Since(start).Seconds(), Outcome: outcome})
}

func (m *Metrics) BunkerFirstCommand(admittedAt time.Time) {
	m.observe(Event{Kind: bunkerCommand, Seconds: time.Since(admittedAt).Seconds()})
}

func (m *Metrics) observe(e Event) {
	if m == nil {
		return
	}
	m.Apply(e)
	if m.Forward != nil {
		m.Forward(e)
	}
}

func (m *Metrics) AdmitRun() {
	if m != nil {
		m.admitted.Inc()
		if m.Forward != nil {
			m.Forward(Event{Kind: "admit_run"})
		}
	}
}

func (m *Metrics) FinishRun(admittedAt time.Time, wasCanceled, wasFailed bool, bunkerSteps int, research bool) {
	m.observe(Event{
		Kind: "finish_run", Seconds: time.Since(admittedAt).Seconds(),
		WasCanceled: wasCanceled, WasFailed: wasFailed,
		BunkerSteps: bunkerSteps, Research: research,
	})
}

// EndVoiceSession counts a voice session that is over, by whether the voice
// harness ever took it up.
func (m *Metrics) EndVoiceSession(taken bool) {
	if m == nil {
		return
	}
	outcome := unused
	if taken {
		outcome = served
	}
	m.ended.WithLabelValues(outcome).Inc()
	if m.Forward != nil {
		m.Forward(Event{Kind: "end_voice_session", Taken: taken})
	}
}

// FinishVoiceReply counts a spoken reply the harness started: sent says
// whether the voice harness took it to its end, and wasFailed whether that
// end was a failure.
func (m *Metrics) FinishVoiceReply(sent, wasFailed bool) {
	if m == nil {
		return
	}
	outcome := completed
	if !sent {
		outcome = stopped
	} else if wasFailed {
		outcome = failed
	}
	m.spoken.WithLabelValues(outcome).Inc()
	if m.Forward != nil {
		m.Forward(Event{Kind: "finish_voice_reply", Sent: sent, WasFailed: wasFailed})
	}
}

// ObserveLegacyKeyProbe counts a check of a key against an account's rows
// from before the key registry: how it ended, the scope it ended in, and
// the rows it tried.
func (m *Metrics) ObserveLegacyKeyProbe(outcome, scope string, rows int) {
	if m != nil {
		m.probes.WithLabelValues(outcome, scope).Observe(float64(rows))
		if m.Forward != nil {
			m.Forward(Event{Kind: "legacy_key_probe", Outcome: outcome, Scope: scope, Rows: rows})
		}
	}
}
