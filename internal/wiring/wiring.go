// Package wiring monta, a partir da config, as peças que o gateway e o worker dividem.
package wiring

import (
	"fmt"
	"net/http"
	"os"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/propagation"

	"github.com/Felps-LDL/llmux/internal/config"
	"github.com/Felps-LDL/llmux/internal/provider"
	"github.com/Felps-LDL/llmux/internal/provider/anthropic"
	"github.com/Felps-LDL/llmux/internal/provider/ollama"
	"github.com/Felps-LDL/llmux/internal/provider/openai"
	"github.com/Felps-LDL/llmux/internal/router"
)

const (
	// Os mesmos nomes que os SDKs oficiais usam: quem já tem a chave no ambiente não
	// precisa mudar nada. A chave nunca vai na config, que tem um exemplo versionado.
	openAIKeyEnv    = "OPENAI_API_KEY"
	anthropicKeyEnv = "ANTHROPIC_API_KEY"
)

// BuildRouter cria um cliente por provedor e monta as rotas da config. Falha para
// nome desconhecido ou chave ausente, porque um erro de configuração precisa
// aparecer na subida, e não como um 502 em cada pedido. attemptTimeout é separado da
// config porque o caminho online e o lote têm prazos diferentes.
func BuildRouter(cfg *config.Config, attemptTimeout time.Duration, getenv func(string) string) (*router.Router, error) {
	providers := make(map[string]provider.Provider, len(cfg.Providers))
	for name, p := range cfg.Providers {
		switch name {
		case "ollama":
			providers[name] = ollama.New(p.BaseURL, newProviderClient())
		case "openai":
			key, err := apiKey(getenv, name, openAIKeyEnv)
			if err != nil {
				return nil, err
			}
			providers[name] = openai.New(p.BaseURL, key, newProviderClient())
		case "anthropic":
			key, err := apiKey(getenv, name, anthropicKeyEnv)
			if err != nil {
				return nil, err
			}
			providers[name] = anthropic.New(p.BaseURL, key, newProviderClient())
		default:
			return nil, fmt.Errorf("provedor %q não é suportado", name)
		}
	}

	routes := make(map[string][]router.Route, len(cfg.Models))
	for model, modelRoutes := range cfg.Models {
		for _, r := range modelRoutes {
			routes[model] = append(routes[model], router.Route{Provider: providers[r.Provider], Model: r.Model})
		}
	}

	return router.New(routes, attemptTimeout, router.BreakerConfig{
		Threshold: cfg.BreakerThreshold,
		Cooldown:  cfg.BreakerCooldown,
	}), nil
}

// newProviderClient cria o cliente HTTP dos adaptadores, com um span por chamada.
// Sem Timeout, pelo motivo documentado nos adaptadores: o prazo vem do contexto.
// O propagador vazio impede o traceparent de sair: os provedores são terceiros, e o
// id do nosso trace não serve para eles e revela ids internos.
func newProviderClient() *http.Client {
	return &http.Client{Transport: otelhttp.NewTransport(http.DefaultTransport,
		otelhttp.WithPropagators(propagation.NewCompositeTextMapPropagator()),
	)}
}

// apiKey lê a chave de um provedor pago. Sem ela, o gateway não sobe: senão cada
// pedido viraria um 502 por causa de um 401 visível só no log.
func apiKey(getenv func(string) string, providerName, env string) (string, error) {
	key := getenv(env)
	if key == "" {
		return "", fmt.Errorf("provedor %q precisa da variável %s", providerName, env)
	}
	return key, nil
}

// LoadConfig lê e valida a config de um arquivo.
func LoadConfig(path string) (*config.Config, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("abrindo config: %w", err)
	}
	defer func() { _ = f.Close() }()

	return config.Load(f)
}
