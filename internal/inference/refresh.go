package inference

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
)

type CatalogCache struct {
	mu    sync.RWMutex
	value *domain.Catalog
}

func (c *CatalogCache) Get() *domain.Catalog      { c.mu.RLock(); defer c.mu.RUnlock(); return c.value }
func (c *CatalogCache) Set(value *domain.Catalog) { c.mu.Lock(); defer c.mu.Unlock(); c.value = value }

func fetchConfig(ctx context.Context, client *http.Client, base, path string, out any) error {
	req, _ := http.NewRequestWithContext(ctx, "GET", base+path, nil)
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return fmt.Errorf("config %s answered %d", path, resp.StatusCode)
	}
	return json.NewDecoder(io.LimitReader(resp.Body, 2<<20)).Decode(out)
}
func (inf *Models) RefreshCatalog(ctx context.Context) error {
	client := &http.Client{Timeout: 15 * time.Second}
	var config []api.Object
	if err := fetchConfig(ctx, client, inf.Controlplane, "/api/config/models", &config); err != nil {
		return err
	}
	c, models := buildCatalog(config, inf.Services["router"])
	// The first catalog may offer only Auto; a later one without models keeps the last.
	if len(c.Models) == 0 && inf.Catalog.Get() != nil {
		return errors.New("the catalog lists no chat model with a context window")
	}
	inf.Offer.Set(models)
	inf.Catalog.Set(c)
	return nil
}

// buildCatalog lists the chat models the controlplane configures, each served
// through the router.
func buildCatalog(config []api.Object, router *Service) (*domain.Catalog, []*Model) {
	prompt := domain.BuiltInPrompt()
	c := &domain.Catalog{Prompt: prompt.SystemPrompt, Rules: prompt.Rules, WidgetHeader: prompt.GenUI.Header, EnabledWidgets: slices.Clone(prompt.GenUI.EnabledWidgets), Models: []api.Object{}, Aliases: map[string]string{}, Presets: domain.BuiltInPresets()}
	var unsized []string
	var models, deprecated []*Model
	for _, definition := range config {
		if api.Str(definition["type"]) != "chat" {
			continue
		}
		if !api.Bool(definition["chat"], false) {
			// A model kept off the chat list still runs the harness's own
			// tasks, within the window the API serves it with.
			if window := api.Int(definition["contextWindowTokens"]); window > 0 && !api.Bool(definition["deprecated"], false) {
				def := maps.Clone(definition)
				def["budgetWindow"] = window
				c.Unlisted = append(c.Unlisted, def)
			}
			continue
		}
		name := api.Str(definition["modelName"])
		c.Listed = append(c.Listed, name)
		for _, alias := range api.Arr(definition["aliases"]) {
			if alias := api.Str(alias); alias != "" {
				c.Aliases[alias] = name
			}
		}
		// The configured window is the only prompt budget a model has.
		configured := api.Int(api.Obj(definition["chatConfig"])["contextWindowTokens"])
		if configured <= 0 {
			unsized = append(unsized, name)
			continue
		}
		def := maps.Clone(definition)
		def["budgetWindow"] = configured
		model := &Model{Name: name, Vision: api.Bool(definition["multimodal"], false), Endpoint: router.URL + chatCompletionsPath, Client: router.Client}
		// A deprecated model still runs the chats that choose it, and is
		// served after every other, which the harness's own tasks take first.
		if api.Bool(definition["deprecated"], false) {
			c.Deprecated = append(c.Deprecated, def)
			deprecated = append(deprecated, model)
			continue
		}
		c.Models = append(c.Models, def)
		models = append(models, model)
	}
	if len(unsized) > 0 {
		slog.Warn("skipping controlplane chat models without a context window", "models", strings.Join(unsized, ", "))
	}
	return c, append(models, deprecated...)
}
