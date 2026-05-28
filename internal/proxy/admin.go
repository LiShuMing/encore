package proxy

import (
	"encoding/json"
	"net"
	"net/http"
	"sort"
	"strconv"
	"time"

	"github.com/jianzhoujz/encore/internal/config"
	"github.com/jianzhoujz/encore/internal/logger"
)

type adminServer struct {
	cfg       config.AdminConfig
	servers   []*Server
	logger    *logger.Logger
	startedAt time.Time
}

type healthResponse struct {
	Status        string            `json:"status"`
	UptimeSeconds int64             `json:"uptimeSeconds"`
	Providers     map[string]string `json:"providers"`
}

type metricsResponse struct {
	WindowSeconds int64                     `json:"windowSeconds"`
	Requests      requestMetricsResponse    `json:"requests"`
	Latency       latencyMetricsResponse    `json:"latency"`
	Providers     []providerMetricsSnapshot `json:"providers"`
	Models        []modelMetricsSnapshot    `json:"models"`
}

type requestMetricsResponse struct {
	Total             int64   `json:"total"`
	Generation        int64   `json:"generation"`
	Metadata          int64   `json:"metadata"`
	RetryRate         float64 `json:"retryRate"`
	CanceledRate      float64 `json:"canceledRate"`
	ProbeCacheHitRate float64 `json:"probeCacheHitRate"`
}

type latencyMetricsResponse struct {
	DurationP50MS int64 `json:"durationP50Ms"`
	DurationP95MS int64 `json:"durationP95Ms"`
	QueueP95MS    int64 `json:"queueP95Ms"`
	UpstreamP95MS int64 `json:"upstreamP95Ms"`
}

type recentRequestsResponse struct {
	Items []requestRecord `json:"items"`
}

type providerListResponse struct {
	Items []providerMetricsSnapshot `json:"items"`
}

type modelListResponse struct {
	Items []modelMetricsSnapshot `json:"items"`
}

func newAdminServer(cfg config.AdminConfig, servers []*Server, log *logger.Logger) *adminServer {
	return &adminServer{
		cfg:       cfg,
		servers:   servers,
		logger:    log,
		startedAt: time.Now(),
	}
}

func (a *adminServer) Start() error {
	addr := net.JoinHostPort(a.cfg.Host, strconv.Itoa(a.cfg.Port))
	if !isLocalAdminHost(a.cfg.Host) {
		a.logger.Error("Admin UI is listening on a non-local address %s. Do not expose it publicly.", addr)
	}
	a.logger.Info("Starting Encore admin API on %s", addr)
	mux := http.NewServeMux()
	mux.HandleFunc("/", a.handleIndex)
	mux.HandleFunc("/admin/api/health", a.handleHealth)
	mux.HandleFunc("/admin/api/metrics", a.handleMetrics)
	mux.HandleFunc("/admin/api/requests/recent", a.handleRecentRequests)
	mux.HandleFunc("/admin/api/providers", a.handleProviders)
	mux.HandleFunc("/admin/api/models", a.handleModels)
	return http.ListenAndServe(addr, mux)
}

func (a *adminServer) handleIndex(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"name": "Encore Admin API",
		"endpoints": []string{
			"/admin/api/health",
			"/admin/api/metrics",
			"/admin/api/requests/recent",
			"/admin/api/providers",
			"/admin/api/models",
		},
	})
}

func (a *adminServer) handleHealth(w http.ResponseWriter, r *http.Request) {
	providers := make(map[string]string)
	for _, srv := range a.servers {
		providers[srv.provider.Name] = "healthy"
	}
	writeJSON(w, http.StatusOK, healthResponse{
		Status:        "ok",
		UptimeSeconds: int64(time.Since(a.startedAt).Seconds()),
		Providers:     providers,
	})
}

// handleMetrics returns a snapshot scoped to admin.metricsWindowSeconds.
// Top-level totals/rates, per-provider, and per-model breakdowns are all
// derived from the same windowed record set so consumers don't see mismatched
// time scales. Lifetime stats are available via /admin/api/providers and
// /admin/api/models.
func (a *adminServer) handleMetrics(w http.ResponseWriter, r *http.Request) {
	requests := a.metricsRecords()

	var totalRetries int64
	var canceled int64
	var cacheHits int64
	var generation int64
	var metadata int64
	var durations []int64
	var queues []int64
	var upstreams []int64
	for _, record := range requests {
		totalRetries += int64(record.Retries)
		if record.Canceled {
			canceled++
		}
		if record.CacheHit {
			cacheHits++
		}
		switch requestClass(record.Class) {
		case requestGeneration:
			generation++
		case requestMetadata:
			metadata++
		}
		durations = append(durations, record.DurationMS)
		queues = append(queues, record.QueueWaitMS)
		upstreams = append(upstreams, record.UpstreamMS)
	}
	total := int64(len(requests))
	writeJSON(w, http.StatusOK, metricsResponse{
		WindowSeconds: int64(a.cfg.MetricsWindowSeconds),
		Requests: requestMetricsResponse{
			Total:             total,
			Generation:        generation,
			Metadata:          metadata,
			RetryRate:         ratio(totalRetries, total),
			CanceledRate:      ratio(canceled, total),
			ProbeCacheHitRate: ratio(cacheHits, total),
		},
		Latency: latencyMetricsResponse{
			DurationP50MS: percentileInt64(durations, 0.50),
			DurationP95MS: percentileInt64(durations, 0.95),
			QueueP95MS:    percentileInt64(queues, 0.95),
			UpstreamP95MS: percentileInt64(upstreams, 0.95),
		},
		Providers: a.windowedProviderSnapshots(requests),
		Models:    a.windowedModelSnapshots(requests),
	})
}

func (a *adminServer) handleRecentRequests(w http.ResponseWriter, r *http.Request) {
	limit := parsePositiveInt(r.URL.Query().Get("limit"), a.cfg.RecentRequests)
	items := a.recentRecords(limit)
	if items == nil {
		items = []requestRecord{}
	}
	writeJSON(w, http.StatusOK, recentRequestsResponse{Items: items})
}

func (a *adminServer) handleProviders(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, providerListResponse{Items: a.providerSnapshots()})
}

func (a *adminServer) handleModels(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, modelListResponse{Items: a.modelSnapshots()})
}

func (a *adminServer) recentRecords(limit int) []requestRecord {
	var out []requestRecord
	for _, srv := range a.servers {
		out = append(out, srv.metrics.recentRequests(limit)...)
	}
	sortRequestsByStart(out)
	if limit > 0 && len(out) > limit {
		out = out[len(out)-limit:]
	}
	return out
}

// windowedProviderSnapshots aggregates the given (already windowed) records
// into per-provider snapshots. Inflight/capacity fields come from the live
// limiter so they reflect "right now" regardless of the window.
func (a *adminServer) windowedProviderSnapshots(records []requestRecord) []providerMetricsSnapshot {
	type acc struct {
		protocol  string
		stats     providerMetricsSnapshot
		durations []int64
		queues    []int64
		upstreams []int64
	}
	byName := make(map[string]*acc)
	for _, srv := range a.servers {
		if _, ok := byName[srv.provider.Name]; !ok {
			byName[srv.provider.Name] = &acc{protocol: srv.provider.Protocol}
		}
	}
	for _, record := range records {
		bucket, ok := byName[record.Provider]
		if !ok {
			bucket = &acc{}
			byName[record.Provider] = bucket
		}
		bucket.stats.TotalRequests++
		switch {
		case record.Status >= 200 && record.Status < 400:
			bucket.stats.Successes++
		case record.Status > 0 || record.Canceled:
			bucket.stats.Errors++
		}
		bucket.stats.Retries += int64(record.Retries)
		if record.Canceled {
			bucket.stats.Canceled++
		}
		if record.CacheHit {
			bucket.stats.CacheHits++
		}
		bucket.durations = append(bucket.durations, record.DurationMS)
		bucket.queues = append(bucket.queues, record.QueueWaitMS)
		bucket.upstreams = append(bucket.upstreams, record.UpstreamMS)
	}

	// Attach live limiter info per server.
	limiter := make(map[string]*Server, len(a.servers))
	for _, srv := range a.servers {
		limiter[srv.provider.Name] = srv
	}

	out := make([]providerMetricsSnapshot, 0, len(byName))
	for name, bucket := range byName {
		snap := bucket.stats
		snap.Name = name
		snap.Protocol = bucket.protocol
		snap.AvgDurationMS = avgInt64(bucket.durations)
		snap.P50DurationMS = percentileInt64(bucket.durations, 0.50)
		snap.P95DurationMS = percentileInt64(bucket.durations, 0.95)
		snap.AvgQueueWaitMS = avgInt64(bucket.queues)
		snap.P95QueueWaitMS = percentileInt64(bucket.queues, 0.95)
		snap.AvgUpstreamMS = avgInt64(bucket.upstreams)
		snap.P95UpstreamMS = percentileInt64(bucket.upstreams, 0.95)
		if srv, ok := limiter[name]; ok {
			snap.InflightGeneration = len(srv.limiter.generation)
			snap.InflightMetadata = len(srv.limiter.metadata)
			snap.GenerationCapacity = cap(srv.limiter.generation)
			snap.MetadataCapacity = cap(srv.limiter.metadata)
		}
		out = append(out, snap)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// windowedModelSnapshots aggregates the given records into per-model snapshots.
func (a *adminServer) windowedModelSnapshots(records []requestRecord) []modelMetricsSnapshot {
	type acc struct {
		stats     modelMetricsSnapshot
		durations []int64
	}
	byKey := make(map[string]*acc)
	for _, record := range records {
		if record.Model == "" {
			continue
		}
		key := record.Provider + "\x00" + record.Model
		bucket := byKey[key]
		if bucket == nil {
			bucket = &acc{stats: modelMetricsSnapshot{Provider: record.Provider, Model: record.Model}}
			byKey[key] = bucket
		}
		bucket.stats.Requests++
		switch {
		case record.Status >= 200 && record.Status < 400:
			bucket.stats.Successes++
		case record.Status > 0 || record.Canceled:
			bucket.stats.Errors++
		}
		bucket.stats.Retries += int64(record.Retries)
		bucket.durations = append(bucket.durations, record.DurationMS)
	}
	out := make([]modelMetricsSnapshot, 0, len(byKey))
	for _, bucket := range byKey {
		bucket.stats.AvgDurationMS = avgInt64(bucket.durations)
		bucket.stats.P95DurationMS = percentileInt64(bucket.durations, 0.95)
		out = append(out, bucket.stats)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Provider == out[j].Provider {
			return out[i].Model < out[j].Model
		}
		return out[i].Provider < out[j].Provider
	})
	return out
}

func (a *adminServer) providerSnapshots() []providerMetricsSnapshot {
	var out []providerMetricsSnapshot
	for _, srv := range a.servers {
		snapshots := srv.metrics.providerSnapshots()
		if len(snapshots) == 0 {
			snapshots = []providerMetricsSnapshot{{
				Name:     srv.provider.Name,
				Protocol: srv.provider.Protocol,
			}}
		}
		for i := range snapshots {
			snapshots[i].InflightGeneration = len(srv.limiter.generation)
			snapshots[i].InflightMetadata = len(srv.limiter.metadata)
			snapshots[i].GenerationCapacity = cap(srv.limiter.generation)
			snapshots[i].MetadataCapacity = cap(srv.limiter.metadata)
		}
		out = append(out, snapshots...)
	}
	if out == nil {
		return []providerMetricsSnapshot{}
	}
	return out
}

func (a *adminServer) modelSnapshots() []modelMetricsSnapshot {
	var out []modelMetricsSnapshot
	for _, srv := range a.servers {
		out = append(out, srv.metrics.modelSnapshots()...)
	}
	if out == nil {
		return []modelMetricsSnapshot{}
	}
	return out
}

func (a *adminServer) metricsRecords() []requestRecord {
	records := a.recentRecords(0)
	if a.cfg.MetricsWindowSeconds <= 0 {
		if records == nil {
			return []requestRecord{}
		}
		return records
	}

	cutoff := time.Now().Add(-time.Duration(a.cfg.MetricsWindowSeconds) * time.Second)
	filtered := make([]requestRecord, 0, len(records))
	for _, record := range records {
		if !record.StartedAt.Before(cutoff) {
			filtered = append(filtered, record)
		}
	}
	return filtered
}

func sortRequestsByStart(records []requestRecord) {
	sort.Slice(records, func(i, j int) bool {
		return records[i].StartedAt.Before(records[j].StartedAt)
	})
}

func writeJSON(w http.ResponseWriter, statusCode int, value interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	_ = json.NewEncoder(w).Encode(value)
}

// parsePositiveInt parses a positive int from a query string, falling back
// to the configured default for empty / invalid / non-positive values. The
// default also acts as a hard cap so a client cannot ask for more recent
// records than admin.recentRequests.
func parsePositiveInt(raw string, fallback int) int {
	if raw == "" {
		return fallback
	}
	value, err := strconv.Atoi(raw)
	if err != nil || value <= 0 {
		return fallback
	}
	if fallback > 0 && value > fallback {
		return fallback
	}
	return value
}

func ratio(numerator, denominator int64) float64 {
	if denominator <= 0 {
		return 0
	}
	return float64(numerator) / float64(denominator)
}

func isLocalAdminHost(host string) bool {
	return host == "127.0.0.1" || host == "localhost" || host == "::1"
}
