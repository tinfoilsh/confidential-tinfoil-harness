package engine

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
)

func TestFormatSearchOutput(t *testing.T) {
	got := formatSearchOutput([]any{
		map[string]any{"title": "Climate Article", "url": "https://example.com/climate", "content": "Global temps are rising.", "published_date": "2026-04-17"},
		map[string]any{"title": " ", "url": "https://example.com/tech", "content": "AI is advancing rapidly."},
	})
	want := "Source: Climate Article\nURL: https://example.com/climate\nPublished: 2026-04-17\nGlobal temps are rising.\n\nSource: Search result\nURL: https://example.com/tech\nAI is advancing rapidly."
	if got != want {
		t.Fatalf("formatted search output:\n%s\nwant:\n%s", got, want)
	}
	if got := formatSearchOutput([]any{}); got != "No safe search results were found." {
		t.Errorf("unexpected empty output = %q", got)
	}
}

func TestFormatFetchFailures(t *testing.T) {
	got := formatFetchFailures([]any{
		map[string]any{"url": "https://ok.test", "status": "completed"},
		map[string]any{"url": "https://a.test", "status": "failed", "error": "timeout"},
		map[string]any{"url": "https://b.test", "status": "failed"},
		map[string]any{"status": "failed", "error": "blocked"},
	})
	if want := "Fetch failed for https://a.test: timeout\nFetch failed for https://b.test.\nFetch failed: blocked"; got != want {
		t.Fatalf("formatted failures %q, want %q", got, want)
	}
}

func TestModelReadsSearchResultsAsCitedText(t *testing.T) {
	search := `{"results":[{"title":" A ","url":"https://a.test","content":"alpha"}],"pii_checked":false,"pii_filter_requests":0}`
	for _, tc := range []struct {
		name, content, want string
		sources             []citationSource
	}{
		{"web_search", search, "Source: A\nURL: https://a.test\nalpha", []citationSource{{url: "https://a.test", title: "A"}}},
		{"web_fetch", `{"pages":[{"url":"https://a.test","content":"alpha"}],"results":[{"url":"https://a.test","status":"completed"}]}`, "Source: Fetched page\nURL: https://a.test\nalpha", []citationSource{{url: "https://a.test", title: "Fetched page"}}},
		{"web_fetch", `{"pages":[{"url":"https://roundup.test/post","content":"See [TechCrunch](https://techcrunch.test/ai) and https://theverge.test/ai."}],"results":[{"url":"https://roundup.test/post","status":"completed"}]}`, "Source: Fetched page\nURL: https://roundup.test/post\nSee [TechCrunch](https://techcrunch.test/ai) and https://theverge.test/ai.", []citationSource{{url: "https://roundup.test/post", title: "Fetched page"}, {url: "https://techcrunch.test/ai", title: "TechCrunch", embedded: true}, {url: "https://theverge.test/ai", embedded: true}}},
		{"web_fetch", `{"results":[{"url":"https://a.test","status":"failed","error":"timeout"}]}`, "Fetch failed for https://a.test: timeout", nil},
		{"web_fetch", `{"results":[]}`, `{"results":[]}`, nil},
		{"web_search", "plain text", "plain text", nil},
		{"render_chart", search, search, nil},
	} {
		if got, sources := modelCopy(tc.name, tc.content); got != tc.want || !reflect.DeepEqual(sources, tc.sources) {
			t.Errorf("%s read %q as %q citing %v, want %q citing %v", tc.name, tc.content, got, sources, tc.want, tc.sources)
		}
	}
}

func TestEmbeddedSourcesReadLinksAsPagesWriteThem(t *testing.T) {
	for content, want := range map[string][]citationSource{
		`Titled [The Verge](<https://verge.test/a> "Verge").`:                     {{url: "https://verge.test/a", title: "The Verge", embedded: true}},
		`Planet [Mercury](https://wiki.test/Mercury_(planet)).`:                   {{url: "https://wiki.test/Mercury_(planet)", title: "Mercury", embedded: true}},
		`4. [vals.ai **deepseek\_flash** ~~beta~~](https://vals.test/flash)`:      {{url: "https://vals.test/flash", title: "vals.ai deepseek_flash beta", embedded: true}},
		`[![Logo](https://cdn.test/logo.png)](https://decoder.test/a)`:            {{url: "https://cdn.test/logo.png", title: "Logo", embedded: true}, {url: "https://decoder.test/a", embedded: true}},
		`<a href="https://register.test/a">The Register</a>, **HTTPS://b.test**!`: {{url: "https://register.test/a", embedded: true}, {url: "HTTPS://b.test", embedded: true}},
		`A relative [link](/launches/a), mailto:a@b.test and https://...`:         nil,
	} {
		if got := embeddedSources(content); !reflect.DeepEqual(got, want) {
			t.Errorf("%q holds %v, want %v", content, got, want)
		}
	}
}

// pageScanBudget is far more than a linear scan of pageScanSize takes and far
// less than a markdown parser's quadratic time on the same text.
const (
	pageScanSize   = 256 << 10
	pageScanBudget = 10 * time.Second
)

func TestEmbeddedSourcesTakeLinearTime(t *testing.T) {
	const link = "](https://a.test/x)"
	nested := func(nesting string) string { return strings.Repeat(nesting, pageScanSize/len(nesting)) }
	pages := []string{"[" + nested("*a_ ") + link}
	for _, nesting := range []string{"> ", "- ", "[a](", "*a_ "} {
		pages = append(pages, nested(nesting)+" [A"+link)
	}
	start := time.Now()
	for _, content := range pages {
		if got := embeddedSources(content); len(got) != 1 || got[0].url != "https://a.test/x" {
			t.Fatalf("a page nested as %.20q holds %v", content, got)
		}
	}
	if took := time.Since(start); took > pageScanBudget {
		t.Fatalf("scanning nested pages took %v", took)
	}
}

func citationsIn(t *testing.T, text string, sources ...citationSource) []domain.URLCitation {
	t.Helper()
	var out []domain.URLCitation
	for _, annotation := range citationAnnotations(text, sources) {
		if annotation.Type != "url_citation" {
			t.Fatalf("annotation type %v", annotation.Type)
		}
		out = append(out, *annotation.URLCitation)
	}
	return out
}

func TestCitationAnnotationsSpanTheLinkLabel(t *testing.T) {
	content := "First claim [Source A](https://example.com/a). Later claim [Source B](https://example.com/b)."
	got := citationsIn(t, content, citationSource{url: "https://example.com/a", title: "Source A"}, citationSource{url: "https://example.com/b", title: "Source B"})
	if len(got) != 2 {
		t.Fatalf("expected 2 annotations, got %v", got)
	}
	for i, label := range []string{"Source A", "Source B"} {
		start, end := got[i].StartIndex, got[i].EndIndex
		if got[i].Title != label || content[start:end] != label || got[i].URL != "https://example.com/"+strings.ToLower(label[len(label)-1:]) {
			t.Errorf("annotation %d: %v", i, got[i])
		}
	}
	if got := citationsIn(t, "Real cite [Known](https://known.example/a) and fake cite [Fake](https://fabricated.example/x).", citationSource{url: "https://known.example/a", title: "Known Source"}); len(got) != 1 || got[0].URL != "https://known.example/a" {
		t.Fatalf("an unknown URL was annotated: %v", got)
	}
	repeated := citationsIn(t, "First [Same](https://example.com/same) and again [Same](https://example.com/same).", citationSource{url: "https://example.com/same", title: "Same"})
	if len(repeated) != 2 || repeated[0].StartIndex >= repeated[1].StartIndex {
		t.Fatalf("repeated citations %v", repeated)
	}
	if got := citationAnnotations("plain text without citations", []citationSource{{url: "https://example.com/a", title: "Source A"}}); got != nil {
		t.Fatalf("plain text was annotated: %v", got)
	}
}

func TestCitationAnnotationsUseCodePointOffsets(t *testing.T) {
	content := "Thin\u202fspace\u202fthen [Page](https://example.com/page)."
	got := citationsIn(t, content, citationSource{url: "https://example.com/page", title: "Page"})
	if len(got) != 1 || string([]rune(content)[got[0].StartIndex:got[0].EndIndex]) != "Page" {
		t.Fatalf("annotations %v", got)
	}
}

func TestCitationAnnotationsMatchURLsWithParentheses(t *testing.T) {
	const planet = "https://en.wikipedia.org/wiki/Mercury_(planet)"
	content := "Mercury is closest to the Sun [Wikipedia](" + planet + ") (see [A](https://a.test/x))."
	got := citationsIn(t, content, citationSource{url: planet, title: "Mercury (planet)"}, citationSource{url: "https://a.test/x", title: "A"})
	want := []domain.URLCitation{
		{URL: planet, Title: "Mercury (planet)", StartIndex: strings.Index(content, "Wikipedia"), EndIndex: strings.Index(content, "Wikipedia") + len("Wikipedia")},
		{URL: "https://a.test/x", Title: "A", StartIndex: strings.Index(content, "[A]") + 1, EndIndex: strings.Index(content, "[A]") + 2},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("annotations %v, want %v", got, want)
	}
}

func TestCitationAnnotationsKeepTheModelsURL(t *testing.T) {
	const recorded = "https://apnews.com/article/ukraine-druzhba-pipeline-7dfc9574bf95a69eda13b1440171e402"
	got := citationsIn(t, "Pipeline repairs are complete [Source: AP News]("+recorded+"/).", citationSource{url: recorded, title: "AP News"})
	if len(got) != 1 || got[0].URL != recorded+"/" || got[0].Title != "AP News" {
		t.Fatalf("annotations %v", got)
	}
}

func TestCitationAnnotationsMatchMarkdownLinkForms(t *testing.T) {
	content := "Ref [TechCrunch][1], titled [The Verge](https://verge.test/a \"Verge\"), angle [Decoder](<https://decoder.test/a>), root [Root](https://root.test/), and code `[Ignored](https://root.test)`.\n\n[1]: https://techcrunch.test/a"
	got := citationsIn(t, content,
		citationSource{url: "https://techcrunch.test/a", title: "TechCrunch"},
		citationSource{url: "https://verge.test/a", title: "The Verge"},
		citationSource{url: "https://decoder.test/a", title: "The Decoder"},
		citationSource{url: "http://root.test", title: "Root"},
	)
	want := []struct {
		label, url, title string
	}{
		{"TechCrunch", "https://techcrunch.test/a", "TechCrunch"},
		{"The Verge", "https://verge.test/a", "The Verge"},
		{"Decoder", "https://decoder.test/a", "The Decoder"},
		{"Root", "https://root.test/", "Root"},
	}
	if len(got) != len(want) {
		t.Fatalf("expected %d annotations, got %v", len(want), got)
	}
	for i, w := range want {
		if label := content[got[i].StartIndex:got[i].EndIndex]; label != w.label || got[i].URL != w.url || got[i].Title != w.title {
			t.Errorf("annotation %d = (%q, %q, %q), want (%q, %q, %q)", i, label, got[i].URL, got[i].Title, w.label, w.url, w.title)
		}
	}
}

func TestCitationTitles(t *testing.T) {
	const source = "https://example.com/article"
	for name, tc := range map[string]struct {
		sources []citationSource
		want    string
	}{
		"whitespace":               {[]citationSource{{url: source, title: " \t\n"}}, source},
		"preserve title":           {[]citationSource{{url: source, title: " Article title "}}, " Article title "},
		"prefer real title":        {[]citationSource{{url: source, title: ""}, {url: source, title: "Article title"}}, "Article title"},
		"prefer over fetched page": {[]citationSource{{url: source, title: "Fetched page"}, {url: source, title: "Article title"}}, "Article title"},
		"prefer top-level over embedded": {
			[]citationSource{{url: source, title: "Link label", embedded: true}, {url: source, title: "Full headline"}},
			"Full headline",
		},
	} {
		if got := citationsIn(t, "See [source]("+source+") for details.", tc.sources...); len(got) != 1 || got[0].Title != tc.want {
			t.Errorf("%s: citation %v, want title %q", name, got, tc.want)
		}
	}
}

func TestNormalizeURL(t *testing.T) {
	for want, inputs := range map[string][]string{
		"https://apnews.com/article/ukraine-druzhba-pipeline-7dfc9574bf95a69eda13b1440171e402": {
			"https://apnews.com/article/ukraine-druzhba-pipeline-7dfc9574bf95a69eda13b1440171e402/",
			"HTTPS://www.Apnews.com/article/ukraine-druzhba-pipeline-7dfc9574bf95a69eda13b1440171e402/?utm_source=exa&srsltid=abc#top\u200B",
		},
		"https://example.com/search?lang=en&q=apple": {"https://example.com/search?q=apple&lang=en"},
		"https://example.com":                        {"https://example.com", "https://example.com/", "http://www.example.com:80/"},
		"https://en.wikipedia.org/wiki/Caf%C3%A9":    {"https://en.wikipedia.org/wiki/Café", "https://en.wikipedia.org/wiki/Caf%C3%A9"},
		"https://example.com/a%2Fb":                  {"https://example.com/a%2Fb", "https://example.com/a%2Fb/"},
		"https://example.com/a%2F":                   {"https://example.com/a%2F"},
		"":                                           {"   "},
	} {
		for _, input := range inputs {
			if got := normalizeURL(input); got != want {
				t.Errorf("normalizeURL(%q) = %q, want %q", input, got, want)
			}
		}
	}
}
