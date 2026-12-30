package engine

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"mime"
	"net/url"
	"path"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/bunker"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
	"github.com/yuin/goldmark/ast"
	"github.com/yuin/goldmark/text"
)

const (
	// researchVaultFetchMaxChars raises the default per-page character cap on
	// Bunker-backed research runs so full primary documents land in
	// /workspace/sources while prompt output remains bounded by MaxToolOutput.
	researchVaultFetchMaxChars = 250_000
	maxResearchSourceBytes     = 32 << 20
	maxResearchVaultBytes      = 256 << 20
	researchIndexFile          = "index.jsonl"
	maxUnverifiedURLsShown     = 10
	maxManifestPreviewEntries  = 25
)

const researchBunkerInstructions = "This research has a private Tinfoil Bunker workspace. Every web_search, web_fetch, and web_download result is automatically archived read-only under " + bunker.SandboxSourcesDir + " alongside " + bunker.SandboxSourcesDir + "/" + researchIndexFile + ". Use web_download when a primary source is a PDF paper, regulatory filing, CSV/TSV/JSON/XLSX/Parquet dataset, or structured file you want to analyze or render in full. Request chatFiles and projectFiles on each command to mount inputs read-only under " + bunker.SandboxUploadsDir + " and " + bunker.SandboxProjectDir + " respectively. Use remote_bash (which runs in an air-gapped sandbox with no network access) to search and cross-reference archived full-text and downloaded sources with rg, jq, sqlite3, Poppler/MuPDF, or Python, verify calculations and tables instead of estimating in text, and maintain working notes (such as plan.md, notes/, and report.md) in the working directory."

type researchSourceEntry struct {
	ID            int    `json:"id"`
	Kind          string `json:"kind"`
	File          string `json:"file"`
	URL           string `json:"url,omitempty"`
	NormalizedURL string `json:"normalizedUrl,omitempty"`
	Title         string `json:"title,omitempty"`
	PublishedDate string `json:"publishedDate,omitempty"`
	Query         string `json:"query,omitempty"`
	FetchedAt     string `json:"fetchedAt"`
	SHA256        string `json:"sha256"`
	Bytes         int    `json:"bytes"`
}

type pendingSourceFile struct {
	name string
	data []byte
}

type researchVault struct {
	now func() time.Time

	mu         sync.Mutex
	entries    []researchSourceEntry
	byPageHash map[string]string
	pending    []pendingSourceFile
	indexDirty bool
	totalBytes int
	searches   int
	pages      int
}

func newResearchVault(now func() time.Time) *researchVault {
	if now == nil {
		now = api.Now
	}
	return &researchVault{
		now:        now,
		byPageHash: map[string]string{},
	}
}

func (v *researchVault) hasPending() bool {
	if v == nil {
		return false
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	return len(v.pending) > 0 || v.indexDirty
}

func (v *researchVault) counts() (searches, pages, archived int) {
	if v == nil {
		return 0, 0, 0
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.searches, v.pages, len(v.entries)
}

func sourceSlug(raw string) string {
	if parsed, err := url.Parse(strings.TrimSpace(raw)); err == nil && parsed.Host != "" {
		host := strings.TrimPrefix(strings.ToLower(parsed.Hostname()), "www.")
		combined := host + "-" + strings.Trim(parsed.Path, "/")
		return artifactSlug(combined)
	}
	return artifactSlug(raw)
}

func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func (v *researchVault) recordToolOutput(toolName, rawArgs, rawContent string) string {
	if v == nil || strings.TrimSpace(rawContent) == "" {
		return ""
	}
	var payload api.Object
	if json.Unmarshal([]byte(rawContent), &payload) != nil || len(payload) == 0 {
		return ""
	}
	var args api.Object
	_ = json.Unmarshal([]byte(domain.HistoryArgs(rawArgs)), &args)

	nowStr := v.now().UTC().Format(time.RFC3339)

	v.mu.Lock()
	defer v.mu.Unlock()

	switch toolName {
	case "web_search":
		v.searches++
		results := api.Arr(payload["results"])
		if len(results) == 0 {
			return ""
		}
		query := strings.TrimSpace(api.Str(args["query"]))
		var doc strings.Builder
		fmt.Fprintf(&doc, "# Web Search: %s\nFetched: %s\nResults: %d\n\n", cmp.Or(query, "(query)"), nowStr, len(results))
		for idx, item := range results {
			r := api.Obj(item)
			title := cmp.Or(strings.TrimSpace(api.Str(r["title"])), "Search result")
			u := strings.TrimSpace(api.Str(r["url"]))
			pub := strings.TrimSpace(api.Str(r["published_date"]))
			text := strings.TrimSpace(api.Str(r["content"]))
			fmt.Fprintf(&doc, "## %d. %s\n", idx+1, title)
			if u != "" {
				fmt.Fprintf(&doc, "URL: %s\n", u)
			}
			if pub != "" {
				fmt.Fprintf(&doc, "Published: %s\n", pub)
			}
			if text != "" {
				doc.WriteString("\n" + text + "\n")
			}
			doc.WriteString("\n")
		}
		body := []byte(doc.String())
		file, ok := v.enqueueLocked("search", sourceSlug(cmp.Or(query, "search")), ".md", researchSourceEntry{
			Kind:      "search",
			Query:     query,
			FetchedAt: nowStr,
			SHA256:    sha256Hex(body),
			Bytes:     len(body),
		}, body)
		if !ok {
			return ""
		}
		return fmt.Sprintf("[Archived in Tinfoil Bunker at %s/%s (%d bytes)]", bunker.SandboxSourcesDir, file, len(body))

	case "web_fetch":
		pages := api.Arr(payload["pages"])
		if len(pages) == 0 {
			return ""
		}
		var notes []string
		for _, item := range pages {
			p := api.Obj(item)
			u := strings.TrimSpace(api.Str(p["url"]))
			text := strings.TrimSpace(api.Str(p["content"]))
			if text == "" {
				continue
			}
			v.pages++
			norm := normalizeURL(u)
			var doc strings.Builder
			fmt.Fprintf(&doc, "URL: %s\nFetched: %s\n\n%s\n", u, nowStr, text)
			body := []byte(doc.String())
			digest := sha256Hex(body)
			dedupKey := norm + "\x00" + sha256Hex([]byte(text))
			if existing, seen := v.byPageHash[dedupKey]; seen {
				notes = append(notes, fmt.Sprintf("[Archived in Tinfoil Bunker at %s/%s (%d bytes)]", bunker.SandboxSourcesDir, existing, len(body)))
				continue
			}
			file, ok := v.enqueueLocked("page", sourceSlug(cmp.Or(u, "page")), ".md", researchSourceEntry{
				Kind:          "page",
				URL:           u,
				NormalizedURL: norm,
				FetchedAt:     nowStr,
				SHA256:        digest,
				Bytes:         len(body),
			}, body)
			if !ok {
				continue
			}
			v.byPageHash[dedupKey] = file
			notes = append(notes, fmt.Sprintf("[Archived in Tinfoil Bunker at %s/%s (%d bytes)]", bunker.SandboxSourcesDir, file, len(body)))
		}
		return strings.Join(notes, "\n")

	case domain.WebDownloadTool:
		res := api.Obj(payload["result"])
		if api.Str(res["status"]) != "completed" {
			return ""
		}
		encoded := strings.TrimSpace(api.Str(res["base64"]))
		if encoded == "" {
			return ""
		}
		raw, err := base64.StdEncoding.DecodeString(encoded)
		if err != nil || len(raw) == 0 {
			return ""
		}
		v.pages++
		u := cmp.Or(strings.TrimSpace(api.Str(res["final_url"])), strings.TrimSpace(api.Str(res["url"])), strings.TrimSpace(api.Str(args["url"])))
		ct := strings.TrimSpace(api.Str(res["content_type"]))
		norm := normalizeURL(u)
		digest := cmp.Or(strings.TrimSpace(api.Str(res["sha256"])), sha256Hex(raw))
		dedupKey := "download\x00" + norm + "\x00" + digest
		if existing, seen := v.byPageHash[dedupKey]; seen {
			return fmt.Sprintf("[Downloaded file available in Tinfoil Bunker at %s/%s (%d bytes)]", bunker.SandboxSourcesDir, existing, len(raw))
		}
		ext, needsTextSidecar := downloadExtension(ct, u)
		file, ok := v.enqueueLocked("file", sourceSlug(cmp.Or(u, "download")), ext, researchSourceEntry{
			Kind:          "download",
			URL:           u,
			NormalizedURL: norm,
			Title:         ct,
			FetchedAt:     nowStr,
			SHA256:        digest,
			Bytes:         len(raw),
		}, raw)
		if !ok {
			return ""
		}
		v.byPageHash[dedupKey] = file
		note := fmt.Sprintf("[Downloaded into Tinfoil Bunker at %s/%s (%d bytes", bunker.SandboxSourcesDir, file, len(raw))
		if ct != "" {
			note += ", " + ct
		}
		note += ")"
		if md := strings.TrimSpace(api.Str(res["markdown"])); md != "" && needsTextSidecar {
			sidecar := safeName(file + ".md")
			mdBytes := []byte(fmt.Sprintf("URL: %s\nFetched: %s\n\n%s\n", u, nowStr, md))
			if v.totalBytes+len(mdBytes) <= maxResearchVaultBytes && len(mdBytes) <= maxResearchSourceBytes {
				v.pending = append(v.pending, pendingSourceFile{name: sidecar, data: mdBytes})
				v.totalBytes += len(mdBytes)
				note += fmt.Sprintf("; extracted Markdown at %s/%s", bunker.SandboxSourcesDir, sidecar)
			}
		}
		return note + "]"
	}
	return ""
}

var mimeExtensions = map[string]string{
	"application/pdf":           ".pdf",
	"text/csv":                  ".csv",
	"application/csv":           ".csv",
	"text/tab-separated-values": ".tsv",
	"application/json":          ".json",
	"application/ld+json":       ".json",
	"application/xml":           ".xml",
	"text/xml":                  ".xml",
	"application/vnd.openxmlformats-officedocument.spreadsheetml.sheet": ".xlsx",
	"application/vnd.apache.parquet":                                    ".parquet",
	"application/x-parquet":                                             ".parquet",
	"text/html":                                                         ".html",
	"text/markdown":                                                     ".md",
	"text/plain":                                                        ".txt",
	"image/png":                                                         ".png",
	"image/jpeg":                                                        ".jpg",
}

func downloadExtension(contentType, rawURL string) (ext string, needsTextSidecar bool) {
	mediaType, _, err := mime.ParseMediaType(contentType)
	if err == nil {
		ext = mimeExtensions[strings.ToLower(mediaType)]
	}
	if ext == "" {
		if parsed, parseErr := url.Parse(rawURL); parseErr == nil {
			candidate := strings.ToLower(path.Ext(parsed.Path))
			if len(candidate) >= 2 && len(candidate) <= 10 {
				valid := true
				for _, r := range candidate[1:] {
					if !((r >= 'a' && r <= 'z') || (r >= '0' && r <= '9')) {
						valid = false
						break
					}
				}
				if valid {
					ext = candidate
				}
			}
		}
	}
	if ext == "" {
		ext = ".bin"
	}
	plainText := slices.Contains([]string{".txt", ".md", ".csv", ".tsv", ".json", ".xml"}, ext)
	return ext, !plainText
}

func (v *researchVault) enqueueLocked(prefix, slug, ext string, entry researchSourceEntry, body []byte) (string, bool) {
	if len(body) == 0 || len(body) > maxResearchSourceBytes || v.totalBytes+len(body) > maxResearchVaultBytes {
		return "", false
	}
	id := len(v.entries) + 1
	file := safeName(fmt.Sprintf("%04d-%s-%s%s", id, prefix, cmp.Or(slug, "source"), ext))
	entry.ID = id
	entry.File = file
	v.entries = append(v.entries, entry)
	v.pending = append(v.pending, pendingSourceFile{name: file, data: body})
	v.totalBytes += len(body)
	v.indexDirty = true
	return file, true
}

func (v *researchVault) indexBytesLocked() []byte {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	for _, entry := range v.entries {
		_ = enc.Encode(entry)
	}
	return buf.Bytes()
}

func (v *researchVault) flush(ctx context.Context, session bunker.Session, chatID string) error {
	for {
		v.mu.Lock()
		var next *pendingSourceFile
		var indexData []byte
		switch {
		case len(v.pending) > 0:
			item := v.pending[0]
			next = &item
		case v.indexDirty:
			indexData = v.indexBytesLocked()
			v.indexDirty = false
		default:
			v.mu.Unlock()
			return nil
		}
		v.mu.Unlock()

		if next != nil {
			err := session.PutResearchSource(ctx, chatID, next.name, bytes.NewReader(next.data))
			if err != nil {
				if ctx.Err() != nil || errors.Is(err, bunker.ErrUnavailable) {
					return cmp.Or(ctx.Err(), err)
				}
				slog.Warn("a research source could not be archived in the Bunker", "file", next.name, "error", err)
				return nil
			}
			v.mu.Lock()
			if len(v.pending) > 0 && v.pending[0].name == next.name {
				v.pending = v.pending[1:]
			}
			v.mu.Unlock()
			continue
		}

		if err := session.PutResearchSource(ctx, chatID, researchIndexFile, bytes.NewReader(indexData)); err != nil {
			v.mu.Lock()
			v.indexDirty = true
			v.mu.Unlock()
			if ctx.Err() != nil || errors.Is(err, bunker.ErrUnavailable) {
				return cmp.Or(ctx.Err(), err)
			}
			slog.Warn("the research source index could not be updated in the Bunker", "error", err)
			return nil
		}
	}
}

// manifest returns a compact overview of archived sources in /workspace/sources
// so the model can locate verbatim primary documents across context folds.
func (v *researchVault) manifest() string {
	if v == nil {
		return ""
	}
	v.mu.Lock()
	entries := slices.Clone(v.entries)
	searches, pages := v.searches, v.pages
	v.mu.Unlock()
	if len(entries) == 0 {
		return ""
	}
	var b strings.Builder
	fmt.Fprintf(&b, "Archived research sources in %s (%d files; %d searches, %d full pages; full ledger in %s/%s):\n",
		bunker.SandboxSourcesDir, len(entries), searches, pages, bunker.SandboxSourcesDir, researchIndexFile)
	start := max(0, len(entries)-maxManifestPreviewEntries)
	if start > 0 {
		fmt.Fprintf(&b, "- ... (%d earlier archived files listed in %s/%s)\n", start, bunker.SandboxSourcesDir, researchIndexFile)
	}
	for _, e := range entries[start:] {
		label := cmp.Or(e.URL, e.Query, e.Kind)
		fmt.Fprintf(&b, "- %s/%s (%s, %d bytes): %s\n", bunker.SandboxSourcesDir, e.File, e.Kind, e.Bytes, label)
	}
	return strings.TrimSpace(b.String())
}

// unverifiedMarkdownURLs returns any HTTP(S) link destinations in markdown
// whose normalized URLs do not appear in verified.
func unverifiedMarkdownURLs(markdown string, verified map[string]bool) []string {
	if markdown == "" {
		return nil
	}
	data := []byte(markdown)
	doc := citationMarkdown.Parse(text.NewReader(data))
	var unverified []string
	seen := map[string]bool{}
	ast.Walk(doc, func(n ast.Node, entering bool) (ast.WalkStatus, error) {
		if !entering {
			return ast.WalkContinue, nil
		}
		node, ok := n.(*ast.Link)
		if !ok {
			return ast.WalkContinue, nil
		}
		dest := strings.TrimSpace(string(node.Destination))
		if !isHTTPURL(dest) {
			return ast.WalkSkipChildren, nil
		}
		key := normalizeURL(dest)
		if key != "" && !verified[key] && !seen[key] {
			seen[key] = true
			unverified = append(unverified, dest)
		}
		return ast.WalkSkipChildren, nil
	})
	return unverified
}
