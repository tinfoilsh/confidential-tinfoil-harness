package engine

import (
	"cmp"
	"encoding/json"
	"fmt"
	"net/url"
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
	"github.com/yuin/goldmark"
	"github.com/yuin/goldmark/ast"
	"github.com/yuin/goldmark/extension"
	"github.com/yuin/goldmark/text"
	"github.com/yuin/goldmark/util"
)

// Search and fetch results as the model reads them, ported from the model
// router (toolruntime/citations/format.go) without its Harmony cursors: every
// model here is asked for markdown links.

const (
	citationInstructions = "Attach sources by embedding a clickable markdown link to the original URL directly after the sentence it supports. Format every citation exactly like this example, copying the punctuation characters verbatim: The sky is blue [Example page](https://example.com/article). Reference 1-2 sources per claim; do not reference every source on every sentence. Copy the URL character-for-character from the tool output: preserve or omit a trailing slash exactly as the tool emitted it, keep query parameters verbatim, and do not append punctuation, whitespace, zero-width characters, or any other character after the URL before the closing parenthesis. Never invent URLs, never paraphrase URLs, and never wrap the link in any other brackets, braces, or quotation marks."
	fetchedPageTitle     = "Fetched page"
)

// citationSource is a page a tool showed the model, which its answer may link.
type citationSource struct {
	url, title string
	embedded   bool
}

var citationMarkdown = goldmark.New(goldmark.WithExtensions(extension.GFM)).Parser()

// modelCopy is a search or fetch result as cited text, with the pages it
// showed; other output is read as it is.
func modelCopy(name, content string) (string, []citationSource) {
	var value api.Object
	if json.Unmarshal([]byte(content), &value) != nil || len(value) == 0 {
		return content, nil
	}
	formatted := ""
	var sources, embedded []citationSource
	switch name {
	case "web_search":
		formatted = formatSearchOutput(value["results"])
		for _, item := range api.Arr(value["results"]) {
			obj := api.Obj(item)
			sources = append(sources, citationSource{url: strings.TrimSpace(api.Str(obj["url"])), title: strings.TrimSpace(api.Str(obj["title"]))})
			embedded = append(embedded, embeddedSources(api.Str(obj["content"]))...)
		}
	case "web_fetch":
		formatted = cmp.Or(formatFetchOutput(value["pages"]), formatFetchFailures(value["results"]))
		for _, item := range api.Arr(value["pages"]) {
			obj := api.Obj(item)
			sources = append(sources, citationSource{url: strings.TrimSpace(api.Str(obj["url"])), title: fetchedPageTitle})
			embedded = append(embedded, embeddedSources(api.Str(obj["content"]))...)
		}
	case domain.WebDownloadTool:
		res := api.Obj(value["result"])
		rawURL := strings.TrimSpace(api.Str(res["url"]))
		finalURL := strings.TrimSpace(api.Str(res["final_url"]))
		if api.Str(res["status"]) == "completed" {
			var out strings.Builder
			out.WriteString("Source: Downloaded file\n")
			if u := cmp.Or(finalURL, rawURL); u != "" {
				fmt.Fprintf(&out, "URL: %s\n", u)
			}
			if ct := strings.TrimSpace(api.Str(res["content_type"])); ct != "" {
				fmt.Fprintf(&out, "Content-Type: %s\n", ct)
			}
			if size := api.Int(res["size_bytes"]); size > 0 {
				fmt.Fprintf(&out, "Size: %d bytes\n", size)
			}
			if sum := strings.TrimSpace(api.Str(res["sha256"])); sum != "" {
				fmt.Fprintf(&out, "SHA-256: %s\n", sum)
			}
			if md := strings.TrimSpace(api.Str(res["markdown"])); md != "" {
				out.WriteString("\n" + md + "\n")
				embedded = append(embedded, embeddedSources(md)...)
			}
			formatted = strings.TrimSpace(out.String())
			for _, u := range []string{rawURL, finalURL} {
				if u != "" {
					sources = append(sources, citationSource{url: u, title: "Downloaded file"})
				}
			}
		} else {
			errMsg := strings.TrimSpace(api.Str(res["error"]))
			switch {
			case rawURL != "" && errMsg != "":
				formatted = fmt.Sprintf("Download failed for %s: %s", rawURL, errMsg)
			case rawURL != "":
				formatted = fmt.Sprintf("Download failed for %s.", rawURL)
			default:
				formatted = "Download failed: " + cmp.Or(errMsg, "unavailable")
			}
		}
	}
	return cmp.Or(formatted, content), append(sources, embedded...)
}

// threadSources collects the pages earlier turns in a chat showed the model,
// from their recorded citations and search/fetch tool results.
func threadSources(messages []domain.Message) []citationSource {
	var sources, embedded []citationSource
	for i := range messages {
		m := &messages[i]
		for _, a := range m.Annotations {
			if a.URLCitation != nil {
				if u := strings.TrimSpace(a.URLCitation.URL); u != "" {
					sources = append(sources, citationSource{url: u, title: a.URLCitation.Title})
				}
			}
		}
		for _, block := range m.Timeline {
			if block.Type != "tool_call" || (block.Name != "web_search" && block.Name != "web_fetch" && block.Name != domain.WebDownloadTool) {
				continue
			}
			display := block.Display
			if display == nil && len(block.Result) > 0 {
				display = domain.SearchDisplay(block.Name, block.Arguments, block.Result)
			}
			if display != nil {
				for _, s := range display.Sources {
					if u := strings.TrimSpace(s.URL); u != "" {
						sources = append(sources, citationSource{url: u, title: strings.TrimSpace(s.Title)})
					}
				}
			}
			if len(block.Result) > 0 {
				value := api.Obj(api.Parsed(block.Result))
				if block.Name == "web_search" {
					for _, item := range api.Arr(value["results"]) {
						obj := api.Obj(item)
						embedded = append(embedded, embeddedSources(api.FirstString(obj["snippet"], obj["content"], obj["text"]))...)
					}
				} else {
					for _, item := range api.Arr(value["pages"]) {
						obj := api.Obj(item)
						embedded = append(embedded, embeddedSources(api.FirstString(obj["text"], obj["content"]))...)
					}
				}
			}
		}
	}
	return append(sources, embedded...)
}

// embeddedLinkPattern finds each HTTP(S) URL in tool output, with the label of
// a markdown link to it when it is written as one. A URL may hold one level of
// balanced parentheses, as Wikipedia's Mercury_(planet) does.
var embeddedLinkPattern = regexp.MustCompile(`(?:\[([^\[\]\n]*)\]\(<?)?((?i:https?)://(?:[^\s()<>"]|\([^\s()<>"]*\))+)`)

const (
	// bareURLTrailers end the sentence or markup around a URL written into
	// prose, not the URL.
	bareURLTrailers = ".,;:!?'*_~]}"
	// maxEmbeddedLabel is the longest link label read as a title. Longer text
	// is not a title, and the bound keeps reading labels linear in the page.
	maxEmbeddedLabel = 300
)

// embeddedSources extracts HTTP(S) links that appeared inside retrieved tool
// content so citations to outbound links read from fetched pages or snippets
// still resolve to verified tool output. Pages are untrusted and long, and a
// markdown parser can take quadratic time on one, so they are scanned with a
// regular expression, which takes linear time.
func embeddedSources(content string) []citationSource {
	if !strings.Contains(content, "://") {
		return nil
	}
	var out []citationSource
	for _, match := range embeddedLinkPattern.FindAllStringSubmatchIndex(content, -1) {
		dest := content[match[4]:match[5]]
		if match[2] < 0 {
			if dest = strings.TrimRight(dest, bareURLTrailers); !strings.HasSuffix(dest, "://") {
				out = append(out, citationSource{url: dest, embedded: true})
			}
			continue
		}
		title := ""
		if label := content[match[2]:match[3]]; len(label) <= maxEmbeddedLabel {
			title = labelText(label)
		}
		if title == dest {
			title = ""
		}
		out = append(out, citationSource{url: dest, title: title, embedded: true})
	}
	return out
}

// labelText is a link label's text without its markdown.
func labelText(label string) string {
	data := []byte(strings.TrimSpace(label))
	var b strings.Builder
	ast.Walk(citationMarkdown.Parse(text.NewReader(data)), func(n ast.Node, entering bool) (ast.WalkStatus, error) {
		if !entering {
			return ast.WalkContinue, nil
		}
		switch node := n.(type) {
		case *ast.Text:
			b.Write(util.UnescapePunctuations(node.Segment.Value(data)))
		case *ast.AutoLink:
			b.Write(node.Label(data))
		}
		return ast.WalkContinue, nil
	})
	return strings.TrimSpace(b.String())
}

func isHTTPURL(raw string) bool {
	cleaned := strings.TrimSpace(stripInvisible(raw))
	lower := strings.ToLower(cleaned)
	return strings.HasPrefix(lower, "http://") || strings.HasPrefix(lower, "https://")
}

func linkLabelSpan(link *ast.Link) (int, int, bool) {
	start, end, found := 0, 0, false
	ast.Walk(link, func(n ast.Node, entering bool) (ast.WalkStatus, error) {
		if !entering {
			return ast.WalkContinue, nil
		}
		t, ok := n.(*ast.Text)
		if !ok || t.Segment.Stop <= t.Segment.Start {
			return ast.WalkContinue, nil
		}
		if !found || t.Segment.Start < start {
			start = t.Segment.Start
		}
		if !found || t.Segment.Stop > end {
			end = t.Segment.Stop
		}
		found = true
		return ast.WalkContinue, nil
	})
	return start, end, found
}

func hasRealTitle(title string) bool {
	trimmed := strings.TrimSpace(title)
	return trimmed != "" && trimmed != fetchedPageTitle
}

func betterSource(existing, candidate citationSource) bool {
	if existing.embedded && !candidate.embedded {
		return hasRealTitle(candidate.title) || !hasRealTitle(existing.title)
	}
	if !existing.embedded && candidate.embedded {
		return !hasRealTitle(existing.title) && hasRealTitle(candidate.title)
	}
	if strings.TrimSpace(existing.title) == "" {
		return strings.TrimSpace(candidate.title) != ""
	}
	return !hasRealTitle(existing.title) && hasRealTitle(candidate.title)
}

// citationAnnotations marks each markdown link in text to a page the run's
// tools showed the model, as chat completions url_citation annotations over
// the link's label, in code points. A source without a title is named by its
// URL; the model's own spelling of the URL is kept.
func citationAnnotations(reply string, sources []citationSource) []domain.Annotation {
	byURL := map[string]citationSource{}
	for _, source := range sources {
		key := normalizeURL(source.url)
		if key == "" {
			continue
		}
		if existing, seen := byURL[key]; !seen || betterSource(existing, source) {
			byURL[key] = source
		}
	}
	if len(byURL) == 0 || reply == "" {
		return nil
	}
	data := []byte(reply)
	doc := citationMarkdown.Parse(text.NewReader(data))
	var annotations []domain.Annotation
	lastByte, lastRune := 0, 0
	runeOffset := func(byteOffset int) int {
		if byteOffset < lastByte {
			lastByte, lastRune = 0, 0
		}
		lastRune += utf8.RuneCount(data[lastByte:byteOffset])
		lastByte = byteOffset
		return lastRune
	}
	ast.Walk(doc, func(n ast.Node, entering bool) (ast.WalkStatus, error) {
		if !entering {
			return ast.WalkContinue, nil
		}
		node, ok := n.(*ast.Link)
		if !ok {
			return ast.WalkContinue, nil
		}
		link := string(node.Destination)
		if !isHTTPURL(link) {
			return ast.WalkSkipChildren, nil
		}
		source, ok := byURL[normalizeURL(link)]
		if !ok {
			return ast.WalkSkipChildren, nil
		}
		start, end, ok := linkLabelSpan(node)
		if !ok {
			return ast.WalkSkipChildren, nil
		}
		title := source.title
		if strings.TrimSpace(title) == "" {
			title = link
		}
		annotations = append(annotations, domain.Annotation{Type: "url_citation", URLCitation: &domain.URLCitation{URL: link, Title: title,
			StartIndex: runeOffset(start), EndIndex: runeOffset(end)}})
		return ast.WalkSkipChildren, nil
	})
	return annotations
}

// trackingParams do not change which page a URL names.
var trackingParams = map[string]bool{
	"utm_source": true, "utm_medium": true, "utm_campaign": true, "utm_term": true, "utm_content": true, "utm_id": true,
	"fbclid": true, "gclid": true, "msclkid": true, "yclid": true,
	"mc_cid": true, "mc_eid": true, "ref": true, "ref_src": true,
	"srsltid": true, "ocid": true, "guccounter": true, "guce_referrer": true, "guce_referrer_sig": true,
	"si": true, "igshid": true,
}

func stripInvisible(raw string) string {
	return strings.Map(func(r rune) rune {
		if unicode.Is(unicode.Cf, r) || r == '\u2028' || r == '\u2029' {
			return -1
		}
		return r
	}, raw)
}

// normalizeURL is the key a cited URL is matched to a source by, across what
// search results and model output disagree on: trailing slashes, www., case,
// tracking parameters, fragments and invisible characters. A string that does
// not parse is its own key.
func normalizeURL(raw string) string {
	raw = strings.TrimSpace(stripInvisible(raw))
	if raw == "" {
		return ""
	}
	parsed, err := url.Parse(raw)
	if err != nil {
		return raw
	}
	parsed.Scheme = strings.ToLower(parsed.Scheme)
	host := strings.TrimPrefix(strings.ToLower(parsed.Host), "www.")
	if parsed.Scheme == "http" {
		host = strings.TrimSuffix(host, ":80")
		parsed.Scheme = "https"
	} else if parsed.Scheme == "https" {
		host = strings.TrimSuffix(host, ":443")
	}
	parsed.Host = host
	if parsed.RawPath != "" {
		trimmed := strings.TrimRight(parsed.RawPath, "/")
		if removed := len(parsed.RawPath) - len(trimmed); removed > 0 {
			parsed.RawPath = trimmed
			if removed <= len(parsed.Path) {
				parsed.Path = parsed.Path[:len(parsed.Path)-removed]
			}
		}
	} else {
		parsed.Path = strings.TrimRight(parsed.Path, "/")
	}
	if query := parsed.Query(); len(query) > 0 {
		for key := range query {
			if trackingParams[strings.ToLower(key)] {
				query.Del(key)
			}
		}
		parsed.RawQuery = query.Encode()
	}
	parsed.Fragment, parsed.RawFragment = "", ""
	return parsed.String()
}

func formatSearchOutput(raw any) string {
	results, _ := raw.([]any)
	if len(results) == 0 {
		return "No safe search results were found."
	}
	var out strings.Builder
	for _, item := range results {
		result, ok := item.(map[string]any)
		if !ok {
			continue
		}
		fmt.Fprintf(&out, "Source: %s\n", cmp.Or(strings.TrimSpace(api.Str(result["title"])), "Search result"))
		if url := strings.TrimSpace(api.Str(result["url"])); url != "" {
			fmt.Fprintf(&out, "URL: %s\n", url)
		}
		if published := strings.TrimSpace(api.Str(result["published_date"])); published != "" {
			fmt.Fprintf(&out, "Published: %s\n", published)
		}
		if content := strings.TrimSpace(api.Str(result["content"])); content != "" {
			out.WriteString(content + "\n")
		}
		out.WriteString("\n")
	}
	return strings.TrimSpace(out.String())
}

// formatFetchOutput is empty when nothing was fetched.
func formatFetchOutput(raw any) string {
	var out strings.Builder
	for _, item := range api.Arr(raw) {
		page, ok := item.(map[string]any)
		if !ok {
			continue
		}
		out.WriteString("Source: Fetched page\n")
		if url := strings.TrimSpace(api.Str(page["url"])); url != "" {
			fmt.Fprintf(&out, "URL: %s\n", url)
		}
		if content := strings.TrimSpace(api.Str(page["content"])); content != "" {
			out.WriteString(content + "\n")
		}
		out.WriteString("\n")
	}
	return strings.TrimSpace(out.String())
}

func formatFetchFailures(raw any) string {
	var lines []string
	for _, item := range api.Arr(raw) {
		result, ok := item.(map[string]any)
		if !ok || strings.TrimSpace(api.Str(result["status"])) == "completed" {
			continue
		}
		url, failure := strings.TrimSpace(api.Str(result["url"])), strings.TrimSpace(api.Str(result["error"]))
		switch {
		case url != "" && failure != "":
			lines = append(lines, fmt.Sprintf("Fetch failed for %s: %s", url, failure))
		case url != "":
			lines = append(lines, fmt.Sprintf("Fetch failed for %s.", url))
		case failure != "":
			lines = append(lines, "Fetch failed: "+failure)
		}
	}
	return strings.Join(lines, "\n")
}
