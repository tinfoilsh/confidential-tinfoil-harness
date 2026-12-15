package server

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"time"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/buckets"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/inference"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/pages"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/search"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/store"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/summarize"
)

// The control plane answers a row's read or write within controlplaneTimeout;
// an attachment moving into buckets may take up to bucketsTimeout.
const (
	controlplaneTimeout = 30 * time.Second
	bucketsTimeout      = 5 * time.Minute
)

func (h *harness) bootChat(ctx context.Context, usageSecret string) error {
	gateway, err := inference.NewGateway()
	if err != nil {
		return err
	}
	if err := h.models.Boot(ctx, gateway, usageSecret); err != nil {
		return err
	}
	// This harness seals rows, stores attachments and keeps the search
	// index itself, with the control plane's service secret, the buckets
	// sidecars beside it, and the embedding model of the inference service.
	// It names chats and labels reasoning with a summary model there,
	// compacts long chats, on the caller's account, with a model whose
	// window holds them, and reads link previews through context.dev.
	secret, bucketsURL, bucket := os.Getenv("SYNC_ENCLAVE_SECRET"), os.Getenv("BUCKETS_URL"), os.Getenv("CHAT_ATTACHMENTS_BUCKET")
	searchURL, searchBucket, apiKey, model := os.Getenv("SEARCH_BUCKETS_URL"), os.Getenv("SEARCH_INDEXES_BUCKET"), os.Getenv("TINFOIL_API_KEY"), os.Getenv("EMBEDDING_MODEL")
	summaryModel, longSummaryModel, contextDevKey := os.Getenv("SUMMARY_MODEL"), os.Getenv("LONG_SUMMARY_MODEL"), os.Getenv("CONTEXT_DEV_API_KEY")
	for _, required := range []struct{ name, value string }{
		{"SYNC_ENCLAVE_SECRET", secret}, {"BUCKETS_URL", bucketsURL}, {"CHAT_ATTACHMENTS_BUCKET", bucket},
		{"SEARCH_BUCKETS_URL", searchURL}, {"SEARCH_INDEXES_BUCKET", searchBucket}, {"TINFOIL_API_KEY", apiKey}, {"EMBEDDING_MODEL", model},
		{"SUMMARY_MODEL", summaryModel}, {"LONG_SUMMARY_MODEL", longSummaryModel}, {"CONTEXT_DEV_API_KEY", contextDevKey},
	} {
		if required.value == "" {
			return fmt.Errorf("%s is required", required.name)
		}
	}
	cp := controlplane.NewClient(h.controlplane, &http.Client{Timeout: controlplaneTimeout}, controlplane.WithServiceSecret(secret))
	authenticator, err := auth.New(ctx, os.Getenv("CLERK_ISSUER"), h.controlplane, cp.SafeguardFlags, cp.TradeFreeKey, h.store.InferenceToken)
	if err != nil {
		return err
	}
	h.auth = authenticator
	bk := buckets.NewClient(bucketsURL, bucket, &http.Client{Timeout: bucketsTimeout})
	if !bk.Configured() {
		return fmt.Errorf("CHAT_ATTACHMENTS_BUCKET %q is not a valid bucket name", bucket)
	}
	sbk := buckets.NewClient(searchURL, searchBucket, &http.Client{Timeout: bucketsTimeout})
	if !sbk.Configured() {
		return fmt.Errorf("SEARCH_INDEXES_BUCKET %q is not a valid bucket name", searchBucket)
	}
	embedder, err := inference.NewEmbedder(gateway, apiKey, model)
	if err != nil {
		return err
	}
	account, err := inference.NewAccount(gateway, apiKey, h.models.Services["gateway"])
	if err != nil {
		return err
	}
	h.summaries = summarize.New(account, &h.models.Catalog, summaryModel, longSummaryModel)
	h.pages = pages.New(contextDevKey)
	rows := &store.Rows{Controlplane: cp, Buckets: bk}
	h.search = search.New(cp, sbk, embedder, rows)
	rows.Index = h.search
	h.store.Controlplane, h.store.Buckets, h.store.Rows, h.store.Search = cp, bk, rows, h.search
	return nil
}
