package observability

import (
	"slices"

	"github.com/prometheus/client_golang/prometheus"
)

const (
	documentCatalog = "document_catalog"
	documentWrite   = "document_index_write"
	cacheHit        = "cache_hit"
	indexHit        = "index_hit"
	missingCard     = "missing"
	invalidCard     = "invalid"

	DocumentSave     = "save"
	DocumentBackfill = "backfill"
	IndexComplete    = "indexed"
	IndexPartial     = "partial"
	IndexRejected    = "rejected"
	IndexFailed      = failed
	IndexUnsealable  = "unsealable"
)

var documentOperations = []string{DocumentSave, DocumentBackfill}
var documentOutcomes = []string{IndexComplete, IndexPartial, IndexRejected, IndexFailed, IndexUnsealable}

// Each condition is counted at most once per listing. No document or
// batch counts cross the worker boundary.
type DocumentCatalog struct {
	CacheHit, IndexHit, Missing, Invalid bool
}

func (m *Metrics) registerDocumentMetrics() {
	m.catalogs = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: namespace, Name: "project_document_catalogs_total",
		Help: "Catalog listings by lookup outcome encountered. A mixed listing counts once in each applicable outcome.",
	}, []string{"outcome"})
	m.writes = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: namespace, Name: "project_document_index_writes_total",
		Help: "Document indexing operations across all batches. Rejected means no submitted revisions matched; failed means the result could not be confirmed.",
	}, []string{"operation", "outcome"})
	m.registry.MustRegister(m.catalogs, m.writes)
	for _, outcome := range []string{cacheHit, indexHit, missingCard, invalidCard} {
		m.catalogs.WithLabelValues(outcome)
	}
	for _, operation := range documentOperations {
		for _, outcome := range documentOutcomes {
			m.writes.WithLabelValues(operation, outcome)
		}
	}
}

func (m *Metrics) ObserveDocumentCatalog(c DocumentCatalog) {
	if c != (DocumentCatalog{}) {
		m.observe(Event{Kind: documentCatalog, Catalog: &c})
	}
}

func (m *Metrics) recordCatalog(c DocumentCatalog) {
	if c.CacheHit {
		m.catalogs.WithLabelValues(cacheHit).Inc()
	}
	if c.IndexHit {
		m.catalogs.WithLabelValues(indexHit).Inc()
	}
	if c.Missing {
		m.catalogs.WithLabelValues(missingCard).Inc()
	}
	if c.Invalid {
		m.catalogs.WithLabelValues(invalidCard).Inc()
	}
}

func validDocumentWrite(operation, outcome string) bool {
	return slices.Contains(documentOperations, operation) && slices.Contains(documentOutcomes, outcome)
}

func (m *Metrics) ObserveDocumentWrite(operation, outcome string) {
	if validDocumentWrite(operation, outcome) {
		m.observe(Event{Kind: documentWrite, Scope: operation, Outcome: outcome})
	}
}
