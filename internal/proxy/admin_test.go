package proxy

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/jianzhoujz/encore/internal/config"
)

func TestAdminMetricsEndpoint(t *testing.T) {
	admin := testAdminServer()
	req := httptest.NewRequest(http.MethodGet, "/admin/api/metrics", nil)
	rec := httptest.NewRecorder()

	admin.handleMetrics(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	var body metricsResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode metrics: %v", err)
	}
	if body.Requests.Total != 2 {
		t.Fatalf("total requests = %d, want 2", body.Requests.Total)
	}
	if body.Requests.Generation != 1 || body.Requests.Metadata != 1 {
		t.Fatalf("generation/metadata = %d/%d, want 1/1", body.Requests.Generation, body.Requests.Metadata)
	}
	if body.Requests.RetryRate != 0.5 {
		t.Fatalf("retry rate = %v, want 0.5", body.Requests.RetryRate)
	}
	if body.Requests.ProbeCacheHitRate != 0.5 {
		t.Fatalf("cache hit rate = %v, want 0.5", body.Requests.ProbeCacheHitRate)
	}
	if len(body.Providers) != 1 {
		t.Fatalf("providers = %d, want 1", len(body.Providers))
	}
	if body.Providers[0].GenerationCapacity != 2 || body.Providers[0].MetadataCapacity != 4 {
		t.Fatalf("capacities = %d/%d, want 2/4",
			body.Providers[0].GenerationCapacity, body.Providers[0].MetadataCapacity)
	}
	if len(body.Models) != 1 || body.Models[0].Model != "pai/glm-5" {
		t.Fatalf("models = %+v, want pai/glm-5", body.Models)
	}
}

func TestAdminRecentRequestsLimit(t *testing.T) {
	admin := testAdminServer()
	req := httptest.NewRequest(http.MethodGet, "/admin/api/requests/recent?limit=1", nil)
	rec := httptest.NewRecorder()

	admin.handleRecentRequests(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	var body recentRequestsResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode recent: %v", err)
	}
	if len(body.Items) != 1 {
		t.Fatalf("recent items = %d, want 1", len(body.Items))
	}
	if body.Items[0].RequestID != "anthropic-2" {
		t.Fatalf("recent item = %q, want anthropic-2", body.Items[0].RequestID)
	}
}

func TestAdminHealthEndpoint(t *testing.T) {
	admin := testAdminServer()
	req := httptest.NewRequest(http.MethodGet, "/admin/api/health", nil)
	rec := httptest.NewRecorder()

	admin.handleHealth(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	var body healthResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode health: %v", err)
	}
	if body.Status != "ok" {
		t.Fatalf("health status = %q, want ok", body.Status)
	}
	if body.Providers["IdeaLab"] != "healthy" {
		t.Fatalf("provider health = %q, want healthy", body.Providers["IdeaLab"])
	}
}

func testAdminServer() *adminServer {
	provider := config.ProviderConfig{
		Name:                "IdeaLab",
		Protocol:            "anthropic",
		MaxConcurrency:      2,
		MetadataConcurrency: 4,
	}
	srv := &Server{
		provider: provider,
		limiter:  newProviderLimiter(provider),
		metrics:  newMetricsStore(10),
	}
	srv.metrics.record(&requestTrace{
		id:           "anthropic-1",
		class:        requestGeneration,
		method:       http.MethodPost,
		path:         "/v1/messages",
		providerName: "IdeaLab",
		model:        "pai/glm-5",
		start:        time.Now().Add(-100 * time.Millisecond),
		queueWait:    10 * time.Millisecond,
		upstreamTime: 50 * time.Millisecond,
		statusCode:   http.StatusOK,
		retries:      1,
	}, "anthropic")
	srv.metrics.record(&requestTrace{
		id:           "anthropic-2",
		class:        requestMetadata,
		method:       http.MethodGet,
		path:         "/v1/models",
		providerName: "IdeaLab",
		start:        time.Now().Add(-10 * time.Millisecond),
		statusCode:   http.StatusNotFound,
		cacheHit:     true,
	}, "anthropic")

	return newAdminServer(config.AdminConfig{
		Enabled:              true,
		Host:                 "127.0.0.1",
		Port:                 9092,
		RecentRequests:       500,
		MetricsWindowSeconds: 900,
	}, []*Server{srv}, nil)
}
