package config

import (
	"encoding/json"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
)

// Config is the top-level configuration structure.
type Config struct {
	Server          ServerConfig              `json:"server"`
	Admin           AdminConfig               `json:"admin"`
	Log             LogConfig                 `json:"log"`
	Retry           RetryConfig               `json:"retry"`
	ActiveProviders ActiveProvidersConfig     `json:"activeProviders"`
	Providers       map[string]ProviderConfig `json:"providers"`
}

// ServerConfig defines the local proxy server listen addresses.
// openaiPort is required; anthropicPort is optional (0 = disabled).
type ServerConfig struct {
	Host          string `json:"host"`
	OpenaiPort    int    `json:"openaiPort"`
	AnthropicPort int    `json:"anthropicPort"`
}

type AdminConfig struct {
	Enabled              bool   `json:"enabled"`
	Host                 string `json:"host"`
	Port                 int    `json:"port"`
	RecentRequests       int    `json:"recentRequests"`
	MetricsWindowSeconds int    `json:"metricsWindowSeconds"`
}

// LogConfig controls log levels for console and file output.
type LogConfig struct {
	ConsoleLevel string `json:"consoleLevel"`
	FileLevel    string `json:"fileLevel"`
}

// RetryConfig defines retry behavior for upstream requests.
type RetryConfig struct {
	MaxRetries    int `json:"maxRetries"`
	RetryInterval int `json:"retryInterval"` // milliseconds
}

// ActiveProvidersConfig maps each protocol to its active provider key.
// An empty string means that protocol is not enabled.
type ActiveProvidersConfig struct {
	OpenAI    string `json:"openai"`
	Anthropic string `json:"anthropic"`
}

// ProviderConfig describes an upstream AI API provider.
type ProviderConfig struct {
	Name                string `json:"name"`
	Protocol            string `json:"protocol"` // "openai" | "anthropic"
	BaseURL             string `json:"baseUrl"`
	APIKey              string `json:"apiKey"`
	ModelsFile          string `json:"models"`              // optional: custom model list JSON filename
	OverrideModel       string `json:"overrideModel"`       // optional: force all requests to use this model name
	MaxConcurrency      int    `json:"maxConcurrency"`      // optional: generation request concurrency, default 1
	MetadataConcurrency int    `json:"metadataConcurrency"` // optional: metadata/probe request concurrency, default 4
}

// ConfigDir returns the path to the Encore config directory.
func ConfigDir() string {
	home, _ := os.UserHomeDir()
	return filepath.Join(home, ".config", "encore")
}

// ActiveProvider returns the provider config for the given protocol
// based on activeProviders mapping. Returns false if not configured.
func (c *Config) ActiveProvider(protocol string) (ProviderConfig, bool) {
	var key string
	switch protocol {
	case "openai":
		key = c.ActiveProviders.OpenAI
	case "anthropic":
		key = c.ActiveProviders.Anthropic
	default:
		return ProviderConfig{}, false
	}
	if key == "" {
		return ProviderConfig{}, false
	}
	p, ok := c.Providers[key]
	return p, ok
}

// Load reads and validates the config from ~/.config/encore/config.json.
func Load() (*Config, error) {
	configPath := filepath.Join(ConfigDir(), "config.json")

	data, err := os.ReadFile(configPath)
	if err != nil {
		return nil, fmt.Errorf("failed to read config file %s: %w", configPath, err)
	}

	// Phase 1: validate all required fields are present in the raw JSON.
	if errs := validateRawJSON(data); len(errs) > 0 {
		return nil, fmt.Errorf("config validation failed:\n  - %s", strings.Join(errs, "\n  - "))
	}

	// Phase 2: unmarshal into struct.
	cfg := defaultConfig()
	if err := json.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("failed to parse config: %w", err)
	}
	applyConfigDefaults(&cfg)
	applyEnvOverrides(&cfg)

	// Phase 3: semantic validation on parsed values.
	if errs := validateConfig(&cfg); len(errs) > 0 {
		return nil, fmt.Errorf("config validation failed:\n  - %s", strings.Join(errs, "\n  - "))
	}

	return &cfg, nil
}

// applyEnvOverrides lets environment variables override config values.
// This allows changing API keys / base URLs without editing config.json.
//
// Source priority (highest to lowest):
//  1. Process environment variables (e.g. export ANTHROPIC_AUTH_TOKEN=...)
//  2. ~/.claude/settings.json → env section (Claude Code's config)
//  3. config.json values (already loaded into cfg)
//
// Recognised keys:
//   - ANTHROPIC_AUTH_TOKEN / ANTHROPIC_API_KEY: overrides apiKey + baseUrl for anthropic providers
//   - ANTHROPIC_BASE_URL:                      overrides baseUrl for anthropic providers
//   - OPENAI_API_KEY:                           overrides apiKey for openai providers
func applyEnvOverrides(cfg *Config) {
	env := loadClaudeSettingsEnv()

	applyAnthropicOverrides(cfg, env)
	applyOpenAIOverrides(cfg, env)
}

// loadClaudeSettingsEnv reads the "env" section from ~/.claude/settings.json.
// Returns nil if the file does not exist or has no env section.
func loadClaudeSettingsEnv() map[string]string {
	home, err := os.UserHomeDir()
	if err != nil {
		return nil
	}
	data, err := os.ReadFile(filepath.Join(home, ".claude", "settings.json"))
	if err != nil {
		return nil
	}
	var raw struct {
		Env map[string]string `json:"env"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil
	}
	return raw.Env
}

// envOrProcess returns the value for key, checking process env first, then
// the settings.json env map.
func envOrProcess(key string, settingsEnv map[string]string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	if settingsEnv != nil {
		return settingsEnv[key]
	}
	return ""
}

func applyAnthropicOverrides(cfg *Config, settingsEnv map[string]string) {
	token := envOrProcess("ANTHROPIC_AUTH_TOKEN", settingsEnv)
	if token == "" {
		token = envOrProcess("ANTHROPIC_API_KEY", settingsEnv)
	}
	baseURL := envOrProcess("ANTHROPIC_BASE_URL", settingsEnv)

	if token == "" && baseURL == "" {
		return
	}
	for key, p := range cfg.Providers {
		if p.Protocol != "anthropic" {
			continue
		}
		if token != "" {
			p.APIKey = token
		}
		if baseURL != "" {
			p.BaseURL = baseURL
		}
		cfg.Providers[key] = p
	}
}

func applyOpenAIOverrides(cfg *Config, settingsEnv map[string]string) {
	key := envOrProcess("OPENAI_API_KEY", settingsEnv)
	baseURL := envOrProcess("OPENAI_BASE_URL", settingsEnv)

	if key == "" && baseURL == "" {
		return
	}
	for k, p := range cfg.Providers {
		if p.Protocol != "openai" {
			continue
		}
		if key != "" {
			p.APIKey = key
		}
		if baseURL != "" {
			p.BaseURL = baseURL
		}
		cfg.Providers[k] = p
	}
}

func defaultConfig() Config {
	return Config{
		Admin: AdminConfig{
			Enabled:              true,
			Host:                 "127.0.0.1",
			Port:                 9092,
			RecentRequests:       500,
			MetricsWindowSeconds: 900,
		},
	}
}

func applyConfigDefaults(cfg *Config) {
	if cfg.Admin.Host == "" {
		cfg.Admin.Host = "127.0.0.1"
	}
	if cfg.Admin.Port == 0 {
		cfg.Admin.Port = 9092
	}
	if cfg.Admin.RecentRequests == 0 {
		cfg.Admin.RecentRequests = 500
	}
	if cfg.Admin.MetricsWindowSeconds == 0 {
		cfg.Admin.MetricsWindowSeconds = 900
	}
}

// validateRawJSON checks that all required fields are present in the raw JSON,
// regardless of their values. This ensures no field is accidentally omitted.
func validateRawJSON(data []byte) []string {
	var errors []string

	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return []string{fmt.Sprintf("invalid JSON: %v", err)}
	}

	// Top-level fields
	topLevel := []string{"server", "log", "retry", "activeProviders", "providers"}
	for _, key := range topLevel {
		if _, ok := raw[key]; !ok {
			errors = append(errors, fmt.Sprintf("missing required field: %s", key))
		}
	}

	// server.*
	if serverRaw, ok := raw["server"]; ok {
		errors = append(errors, checkObjectKeys(serverRaw, "server", []string{"host", "openaiPort"})...)
	}

	// log.*
	if logRaw, ok := raw["log"]; ok {
		errors = append(errors, checkObjectKeys(logRaw, "log", []string{"consoleLevel", "fileLevel"})...)
	}

	// retry.*
	if retryRaw, ok := raw["retry"]; ok {
		errors = append(errors, checkObjectKeys(retryRaw, "retry", []string{"maxRetries", "retryInterval"})...)
	}

	// activeProviders.*
	if apRaw, ok := raw["activeProviders"]; ok {
		errors = append(errors, checkObjectKeys(apRaw, "activeProviders", []string{"openai", "anthropic"})...)
	}

	// providers.*
	if providersRaw, ok := raw["providers"]; ok {
		var providers map[string]json.RawMessage
		if err := json.Unmarshal(providersRaw, &providers); err != nil {
			errors = append(errors, "field 'providers' must be an object")
		} else {
			for key, providerRaw := range providers {
				prefix := fmt.Sprintf("providers.%s", key)
				errors = append(errors, checkObjectKeys(providerRaw, prefix, []string{"name", "protocol", "baseUrl", "apiKey"})...)
			}
		}
	}

	return errors
}

// checkObjectKeys verifies that the given JSON value is an object containing all required keys.
func checkObjectKeys(raw json.RawMessage, prefix string, keys []string) []string {
	var errors []string
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil {
		return []string{fmt.Sprintf("field '%s' must be an object", prefix)}
	}
	for _, key := range keys {
		if _, ok := obj[key]; !ok {
			errors = append(errors, fmt.Sprintf("missing required field: %s.%s", prefix, key))
		}
	}
	return errors
}

// validateConfig performs semantic validation on the parsed config struct.
func validateConfig(cfg *Config) []string {
	var errors []string

	// server
	if cfg.Server.Host == "" {
		errors = append(errors, "server.host cannot be empty")
	}
	if cfg.Server.OpenaiPort <= 0 || cfg.Server.OpenaiPort > 65535 {
		errors = append(errors, "server.openaiPort must be between 1 and 65535")
	}
	if cfg.Server.AnthropicPort < 0 || cfg.Server.AnthropicPort > 65535 {
		errors = append(errors, "server.anthropicPort must be between 0 and 65535 (0 = disabled)")
	}
	if cfg.Server.OpenaiPort == cfg.Server.AnthropicPort && cfg.Server.AnthropicPort != 0 {
		errors = append(errors, "server.openaiPort and server.anthropicPort must be different")
	}

	if cfg.Admin.Enabled {
		if cfg.Admin.Host == "" {
			errors = append(errors, "admin.host cannot be empty")
		}
		if cfg.Admin.Port <= 0 || cfg.Admin.Port > 65535 {
			errors = append(errors, "admin.port must be between 1 and 65535")
		}
		if cfg.Admin.Port == cfg.Server.OpenaiPort || cfg.Admin.Port == cfg.Server.AnthropicPort {
			errors = append(errors, "admin.port must be different from proxy ports")
		}
	}
	if cfg.Admin.RecentRequests < 0 {
		errors = append(errors, "admin.recentRequests must be zero or positive")
	}
	if cfg.Admin.MetricsWindowSeconds < 0 {
		errors = append(errors, "admin.metricsWindowSeconds must be zero or positive")
	}

	// log
	validLevels := map[string]bool{"verbose": true, "debug": true, "info": true, "error": true}
	if !validLevels[cfg.Log.ConsoleLevel] {
		errors = append(errors, fmt.Sprintf("log.consoleLevel must be one of: verbose, debug, info, error (got: %q)", cfg.Log.ConsoleLevel))
	}
	if !validLevels[cfg.Log.FileLevel] {
		errors = append(errors, fmt.Sprintf("log.fileLevel must be one of: verbose, debug, info, error (got: %q)", cfg.Log.FileLevel))
	}

	// retry
	if cfg.Retry.MaxRetries <= 0 {
		errors = append(errors, "retry.maxRetries must be a positive number")
	}
	if cfg.Retry.RetryInterval <= 0 {
		errors = append(errors, "retry.retryInterval must be a positive number (milliseconds)")
	}

	// activeProviders — at least one must be set
	ap := cfg.ActiveProviders
	if ap.OpenAI == "" && ap.Anthropic == "" {
		errors = append(errors, "activeProviders must have at least one non-empty provider (openai or anthropic)")
	}

	// activeProviders references must exist and match protocol
	if ap.OpenAI != "" {
		if p, ok := cfg.Providers[ap.OpenAI]; !ok {
			errors = append(errors, fmt.Sprintf("activeProviders.openai %q does not match any key in providers", ap.OpenAI))
		} else if p.Protocol != "openai" {
			errors = append(errors, fmt.Sprintf("activeProviders.openai %q points to a provider with protocol %q, expected \"openai\"", ap.OpenAI, p.Protocol))
		}
	}
	if ap.Anthropic != "" {
		if p, ok := cfg.Providers[ap.Anthropic]; !ok {
			errors = append(errors, fmt.Sprintf("activeProviders.anthropic %q does not match any key in providers", ap.Anthropic))
		} else if p.Protocol != "anthropic" {
			errors = append(errors, fmt.Sprintf("activeProviders.anthropic %q points to a provider with protocol %q, expected \"anthropic\"", ap.Anthropic, p.Protocol))
		}
	}

	// providers
	if len(cfg.Providers) == 0 {
		errors = append(errors, "providers must contain at least one provider")
	}

	// each provider
	validProtocols := map[string]bool{"openai": true, "anthropic": true}
	for key, p := range cfg.Providers {
		prefix := fmt.Sprintf("providers.%s", key)
		if p.Name == "" {
			errors = append(errors, fmt.Sprintf("%s.name cannot be empty", prefix))
		}
		if !validProtocols[p.Protocol] {
			errors = append(errors, fmt.Sprintf("%s.protocol must be one of: openai, anthropic (got: %q)", prefix, p.Protocol))
		}
		if p.BaseURL == "" {
			errors = append(errors, fmt.Sprintf("%s.baseUrl cannot be empty", prefix))
		}
		if p.APIKey == "" {
			errors = append(errors, fmt.Sprintf("%s.apiKey cannot be empty", prefix))
		}
		if p.MaxConcurrency < 0 {
			errors = append(errors, fmt.Sprintf("%s.maxConcurrency must be zero or positive", prefix))
		}
		if p.MetadataConcurrency < 0 {
			errors = append(errors, fmt.Sprintf("%s.metadataConcurrency must be zero or positive", prefix))
		}
		if isLoopbackURL(p.BaseURL, cfg.Server) {
			errors = append(errors, fmt.Sprintf("%s.baseUrl (%s) points to this proxy's own listen address — this would cause an infinite request loop (check ANTHROPIC_BASE_URL / OPENAI_BASE_URL env vars)", prefix, p.BaseURL))
		}
	}

	return errors
}

// isLoopbackURL checks whether a provider baseUrl points to one of this
// proxy's own listen addresses, which would create an infinite request loop.
func isLoopbackURL(baseURL string, srv ServerConfig) bool {
	u, err := url.Parse(baseURL)
	if err != nil {
		return false
	}
	host := u.Hostname()
	port := u.Port()

	ip := net.ParseIP(host)
	if ip == nil {
		if addrs, err := net.LookupHost(host); err == nil {
			for _, a := range addrs {
				if ip = net.ParseIP(a); ip != nil && ip.IsLoopback() {
					break
				}
				ip = nil
			}
		}
	}
	if ip == nil || !ip.IsLoopback() {
		return false
	}

	var targetPort int
	if port != "" {
		if _, err := fmt.Sscanf(port, "%d", &targetPort); err != nil {
			return false
		}
	} else {
		switch u.Scheme {
		case "http":
			targetPort = 80
		case "https":
			targetPort = 443
		}
	}

	if srv.OpenaiPort != 0 && targetPort == srv.OpenaiPort {
		return true
	}
	if srv.AnthropicPort != 0 && targetPort == srv.AnthropicPort {
		return true
	}
	return false
}
