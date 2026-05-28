package proxy

import (
	"testing"
	"time"
)

func TestRequestRingKeepsMostRecentRecords(t *testing.T) {
	ring := newRequestRing(3)
	for _, id := range []string{"1", "2", "3", "4"} {
		ring.add(requestRecord{RequestID: id})
	}

	got := ring.list(10)
	if len(got) != 3 {
		t.Fatalf("expected 3 records, got %d", len(got))
	}
	for i, want := range []string{"2", "3", "4"} {
		if got[i].RequestID != want {
			t.Fatalf("record %d = %q, want %q", i, got[i].RequestID, want)
		}
	}
}

func TestMetricsStoreRecordsProviderAndModelStats(t *testing.T) {
	store := newMetricsStore(10)
	start := time.Now().Add(-150 * time.Millisecond)
	store.record(&requestTrace{
		id:           "anthropic-1",
		class:        requestGeneration,
		method:       "POST",
		path:         "/v1/messages",
		providerName: "IdeaLab",
		model:        "pai/glm-5",
		start:        start,
		queueWait:    20 * time.Millisecond,
		upstreamTime: 80 * time.Millisecond,
		retries:      2,
		maxRetries:   10,
		statusCode:   200,
	}, "anthropic")
	store.record(&requestTrace{
		id:           "anthropic-2",
		class:        requestMetadata,
		method:       "GET",
		path:         "/v1/models",
		providerName: "IdeaLab",
		start:        time.Now().Add(-5 * time.Millisecond),
		statusCode:   404,
		cacheHit:     true,
	}, "anthropic")

	recent := store.recentRequests(10)
	if len(recent) != 2 {
		t.Fatalf("expected 2 recent records, got %d", len(recent))
	}

	provider, ok := store.providerSnapshot("IdeaLab")
	if !ok {
		t.Fatal("expected provider metrics")
	}
	if provider.TotalRequests != 2 {
		t.Fatalf("provider total requests = %d, want 2", provider.TotalRequests)
	}
	if provider.Successes != 1 || provider.Errors != 1 {
		t.Fatalf("provider successes/errors = %d/%d, want 1/1", provider.Successes, provider.Errors)
	}
	if provider.Retries != 2 {
		t.Fatalf("provider retries = %d, want 2", provider.Retries)
	}
	if provider.CacheHits != 1 {
		t.Fatalf("provider cache hits = %d, want 1", provider.CacheHits)
	}
	if provider.P95QueueWaitMS != 20 {
		t.Fatalf("provider p95 queue = %d, want 20", provider.P95QueueWaitMS)
	}

	model, ok := store.modelSnapshot("IdeaLab", "pai/glm-5")
	if !ok {
		t.Fatal("expected model metrics")
	}
	if model.Requests != 1 || model.Successes != 1 || model.Retries != 2 {
		t.Fatalf("model requests/successes/retries = %d/%d/%d, want 1/1/2",
			model.Requests, model.Successes, model.Retries)
	}
}

func TestPercentileInt64(t *testing.T) {
	values := []int64{100, 20, 50, 10, 80}
	if got := percentileInt64(values, 0.50); got != 50 {
		t.Fatalf("p50 = %d, want 50", got)
	}
	if got := percentileInt64(values, 0.95); got != 100 {
		t.Fatalf("p95 = %d, want 100", got)
	}
}
