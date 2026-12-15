package inference

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"time"

	routerconfig "github.com/tinfoilsh/confidential-model-router/config"
)

const (
	// routerConfigPath is where the control plane serves the model router's
	// live config: the hosts of every model and service the routers reach,
	// and the callers that hosts are reserved for. It answers only the
	// addresses of Tinfoil's hosts.
	routerConfigPath = "/api/shim/router-config"
	// routerConfigTimeout bounds one reading of the config, and
	// maxRouterConfigBytes its size.
	routerConfigTimeout  = 15 * time.Second
	maxRouterConfigBytes = 1 << 20
)

// RefreshRouterConfig reads the router config and gives each replicated
// service the hosts it lists for it. Nothing in it is trusted but which
// callers a model's replicas are reserved for: a host serves only once it
// attests. A reading that fails, or that the router's own parser refuses,
// keeps the last.
func (inf *Models) RefreshRouterConfig(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, routerConfigTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, inf.Controlplane+routerConfigPath, nil)
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("the router config answered %d", resp.StatusCode)
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxRouterConfigBytes+1))
	if err != nil {
		return err
	}
	if len(raw) > maxRouterConfigBytes {
		return errors.New("the router config exceeds its size limit")
	}
	config, err := routerconfig.FromBytes(raw)
	if err != nil {
		return err
	}
	inf.routerConfig.Store(config)
	for _, service := range inf.Replicated {
		hosts := config.Models[service.name].Hostnames
		if len(hosts) == 0 {
			slog.Warn("the router config lists no host for a service", "service", service.name)
		}
		service.list(hosts)
	}
	return nil
}
