package proxy

import (
	"bytes"
	"compress/gzip"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jianzhoujz/encore/internal/config"
	"github.com/klauspost/compress/zstd"
)

func TestCheckFor400ErrorDetectsNestedDetailMessageThrottle(t *testing.T) {
	body := `{"success":false,"message":"模型提供方错误","data":null,"code":"MPE-001","detailMessage":"{\"error\":{\"error_code\":\"COMPAT_001\",\"error_message\":\"Upstream returned error in compatible forwarding: upstream 500 Internal Server Error: {\\\"request_id\\\":\\\"2d363d9d-e2a0-4311-b5a7-3b76fff23a3a\\\",\\\"code\\\":\\\"ServiceUnavailable\\\",\\\"message\\\":\\\"<503> InternalError.Algo: An error occurred in model serving, error message is: [Too many requests. Your requests are being throttled due to system capacity limits. Please try again later.]\\\"}\",\"error_message_cn\":\"兼容转发上游返回错误: upstream 500 Internal Server Error: {\\\"request_id\\\":\\\"2d363d9d-e2a0-4311-b5a7-3b76fff23a3a\\\",\\\"code\\\":\\\"ServiceUnavailable\\\",\\\"message\\\":\\\"<503> InternalError.Algo: An error occurred in model serving, error message is: [Too many requests. Your requests are being throttled due to system capacity limits. Please try again later.]\\\"}\"}}"}`
	resp := responseWithBody(http.StatusBadRequest, body)

	retryable, errMsg := checkFor400Error(resp, []byte(body))
	if !retryable {
		t.Fatal("expected nested detailMessage throttle to be retryable")
	}
	if !strings.Contains(strings.ToLower(errMsg), "too many requests") {
		t.Fatalf("expected retryable message to include upstream throttle, got %q", errMsg)
	}
}

func TestCheckFor400ErrorLeavesValidationErrorNonRetryable(t *testing.T) {
	body := `{"error":{"message":"invalid model name","code":"invalid_request_error"}}`
	resp := responseWithBody(http.StatusBadRequest, body)

	retryable, errMsg := checkFor400Error(resp, []byte(body))
	if retryable {
		t.Fatalf("expected validation error to be non-retryable, got %q", errMsg)
	}
}

func TestDecodeBodyGzip(t *testing.T) {
	original := `{"hello":"world"}`
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write([]byte(original)); err != nil {
		t.Fatalf("gzip write: %v", err)
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("gzip close: %v", err)
	}

	headers := http.Header{"Content-Encoding": []string{"gzip"}}
	got := decodeBody(headers, buf.Bytes())
	if string(got) != original {
		t.Fatalf("expected decoded body %q, got %q", original, got)
	}
}

func TestDecodeBodyZstd(t *testing.T) {
	original := `event: error
data: {"type":"error","error":{"type":"overloaded_error","message":"service unavailable"}}`
	var buf bytes.Buffer
	zw, err := zstd.NewWriter(&buf)
	if err != nil {
		t.Fatalf("zstd writer: %v", err)
	}
	if _, err := zw.Write([]byte(original)); err != nil {
		t.Fatalf("zstd write: %v", err)
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("zstd close: %v", err)
	}

	headers := http.Header{"Content-Encoding": []string{"zstd"}}
	got := decodeBody(headers, buf.Bytes())
	if string(got) != original {
		t.Fatalf("expected decoded body %q, got %q", original, got)
	}
}

func TestDecodeBodyIdentityPassthrough(t *testing.T) {
	body := []byte(`{"plain":"json"}`)
	got := decodeBody(http.Header{}, body)
	if !bytes.Equal(got, body) {
		t.Fatalf("expected identity passthrough, got %q", got)
	}
}

func TestDecodeBodyUnknownEncodingFallsBack(t *testing.T) {
	body := []byte("not actually brotli")
	headers := http.Header{"Content-Encoding": []string{"br"}}
	got := decodeBody(headers, body)
	if !bytes.Equal(got, body) {
		t.Fatalf("expected raw body fallback for unsupported encoding, got %q", got)
	}
}

func TestTruncateBodyScrubsControlCharacters(t *testing.T) {
	// BEL, ESC, CR, NUL — all of which would corrupt or hijack the terminal
	// when written to the proxy's stdout via the logger.
	dirty := []byte("event: hi\x07\x1b]9;evil\x07\x00\x0dmore")
	got := truncateBody(dirty, 200)
	for _, ch := range []rune{'\x07', '\x1b', '\x00', '\x0d'} {
		if strings.ContainsRune(got, ch) {
			t.Fatalf("expected control character %#x to be scrubbed, got %q", ch, got)
		}
	}
	if !strings.Contains(got, "event: hi") {
		t.Fatalf("expected readable text to survive sanitization, got %q", got)
	}
}

func TestOSC9NotificationSequenceSanitizesControlCharacters(t *testing.T) {
	seq := osc9NotificationSequence("Encore retry\n1/3: too many requests\x1b]9;injected\x07")

	if !strings.HasPrefix(seq, "\x1b]9;") {
		t.Fatalf("expected OSC 9 prefix, got %q", seq)
	}
	if !strings.HasSuffix(seq, "\x07") {
		t.Fatalf("expected BEL terminator, got %q", seq)
	}

	payload := strings.TrimSuffix(strings.TrimPrefix(seq, "\x1b]9;"), "\x07")
	if strings.ContainsAny(payload, "\x00\x07\x1b\n\r\t") {
		t.Fatalf("payload contains unsafe control characters: %q", payload)
	}
	if !strings.Contains(payload, "Encore retry 1/3: too many requests") {
		t.Fatalf("expected sanitized retry message, got %q", payload)
	}
}

func TestRetryableStatusReasonIncludesStatusAndBody(t *testing.T) {
	got := retryableStatusReason(http.StatusTooManyRequests, `{"error":"too many requests"}`)
	want := `HTTP 429 Too Many Requests: {"error":"too many requests"}`
	if got != want {
		t.Fatalf("expected %q, got %q", want, got)
	}
}

func TestClassifyRequest(t *testing.T) {
	tests := []struct {
		method string
		path   string
		want   requestClass
	}{
		{http.MethodPost, "/v1/messages", requestGeneration},
		{http.MethodPost, "/v1/chat/completions", requestGeneration},
		{http.MethodGet, "/v1/models", requestMetadata},
		{http.MethodGet, "/api/tags", requestMetadata},
	}

	for _, tt := range tests {
		req := httptest.NewRequest(tt.method, tt.path, nil)
		if got := classifyRequest(req); got != tt.want {
			t.Fatalf("classifyRequest(%s %s) = %s, want %s", tt.method, tt.path, got, tt.want)
		}
	}
}

func TestAcquireSlotSerializesGenerationAtConcurrencyOne(t *testing.T) {
	srv := &Server{limiter: newProviderLimiter(config.ProviderConfig{MaxConcurrency: 1, MetadataConcurrency: 4})}

	release1, _, err := srv.acquireSlot(context.Background(), requestGeneration)
	if err != nil {
		t.Fatalf("first acquire: %v", err)
	}

	// Second generation acquire must block until release1 runs.
	type result struct {
		queue time.Duration
		err   error
		release func()
	}
	resultCh := make(chan result, 1)
	go func() {
		release2, queue, err := srv.acquireSlot(context.Background(), requestGeneration)
		resultCh <- result{queue: queue, err: err, release: release2}
	}()

	select {
	case <-resultCh:
		t.Fatal("second generation acquire returned before slot was released")
	case <-time.After(20 * time.Millisecond):
	}

	release1()
	select {
	case r := <-resultCh:
		if r.err != nil {
			t.Fatalf("second acquire after release: %v", r.err)
		}
		if r.queue < 15*time.Millisecond {
			t.Fatalf("expected queue wait >= ~20ms, got %v", r.queue)
		}
		r.release()
	case <-time.After(time.Second):
		t.Fatal("second generation acquire never returned")
	}
}

func TestAcquireSlotMetadataDoesNotBlockGeneration(t *testing.T) {
	srv := &Server{limiter: newProviderLimiter(config.ProviderConfig{MaxConcurrency: 1, MetadataConcurrency: 1})}

	releaseMeta, _, err := srv.acquireSlot(context.Background(), requestMetadata)
	if err != nil {
		t.Fatalf("metadata acquire: %v", err)
	}
	defer releaseMeta()

	// Generation acquire should succeed immediately even though metadata is held.
	releaseGen, queue, err := srv.acquireSlot(context.Background(), requestGeneration)
	if err != nil {
		t.Fatalf("generation acquire while metadata held: %v", err)
	}
	if queue > 5*time.Millisecond {
		t.Fatalf("generation queue wait should be ~0, got %v", queue)
	}
	releaseGen()
}

func TestAcquireSlotCancelsOnContextDone(t *testing.T) {
	srv := &Server{limiter: newProviderLimiter(config.ProviderConfig{MaxConcurrency: 1, MetadataConcurrency: 1})}

	release, _, err := srv.acquireSlot(context.Background(), requestGeneration)
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	defer release()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, _, err := srv.acquireSlot(ctx, requestGeneration); err == nil {
		t.Fatal("expected context cancellation error")
	}
}

func TestMaxRetriesForReducesMetadataBudget(t *testing.T) {
	cfg := &config.Config{}
	cfg.Retry.MaxRetries = 5
	srv := &Server{config: cfg}

	cases := []struct {
		method string
		path   string
		want   int
	}{
		{http.MethodGet, "/v1/models", 1},
		{http.MethodGet, "/api/tags", 1},
		{http.MethodPost, "/v1/messages", 5},
		{http.MethodPost, "/v1/chat/completions", 5},
		{http.MethodGet, "/v1/messages", 5}, // generation path even via GET keeps full budget
	}
	for _, tc := range cases {
		req := httptest.NewRequest(tc.method, tc.path, nil)
		if got := srv.maxRetriesFor(req); got != tc.want {
			t.Fatalf("maxRetriesFor(%s %s) = %d, want %d", tc.method, tc.path, got, tc.want)
		}
	}
}

func TestProbeCacheEvictsAtMaxEntries(t *testing.T) {
	cache := newProbeCache(time.Hour, 2)
	cache.set("a", http.StatusNotFound)
	cache.set("b", http.StatusNotFound)
	cache.set("c", http.StatusNotFound) // forces eviction of a or b

	if len(cache.entries) > 2 {
		t.Fatalf("cache should be capped at 2 entries, got %d", len(cache.entries))
	}
	if _, ok := cache.get("c"); !ok {
		t.Fatal("most recently set key should be retained")
	}
}

func TestProviderLimiterDefaultsAndOverrides(t *testing.T) {
	defaultLimiter := newProviderLimiter(config.ProviderConfig{})
	if got := cap(defaultLimiter.generation); got != 1 {
		t.Fatalf("default generation concurrency = %d, want 1", got)
	}
	if got := cap(defaultLimiter.metadata); got != 4 {
		t.Fatalf("default metadata concurrency = %d, want 4", got)
	}

	customLimiter := newProviderLimiter(config.ProviderConfig{
		MaxConcurrency:      3,
		MetadataConcurrency: 7,
	})
	if got := cap(customLimiter.generation); got != 3 {
		t.Fatalf("custom generation concurrency = %d, want 3", got)
	}
	if got := cap(customLimiter.metadata); got != 7 {
		t.Fatalf("custom metadata concurrency = %d, want 7", got)
	}
}

func TestRetryDelayUsesRetryAfterSeconds(t *testing.T) {
	headers := http.Header{"Retry-After": []string{"2"}}
	if got := retryDelay(headers, 100*time.Millisecond); got != 2*time.Second {
		t.Fatalf("retryDelay = %v, want 2s", got)
	}
}

func TestExtractRequestModel(t *testing.T) {
	got := extractRequestModel([]byte(`{"model":"pai/glm-5","messages":[]}`))
	if got != "pai/glm-5" {
		t.Fatalf("extractRequestModel = %q", got)
	}
}

func TestProbeCacheStoresAndExpires(t *testing.T) {
	cache := newProbeCache(10*time.Millisecond, 2)
	cache.set("provider\x00GET\x00/models\x00", http.StatusNotFound)

	got, ok := cache.get("provider\x00GET\x00/models\x00")
	if !ok || got != http.StatusNotFound {
		t.Fatalf("expected cache hit 404, got status=%d ok=%t", got, ok)
	}

	time.Sleep(20 * time.Millisecond)
	if _, ok := cache.get("provider\x00GET\x00/models\x00"); ok {
		t.Fatal("expected expired cache entry to miss")
	}
}

func TestShouldCacheProbeResponse(t *testing.T) {
	if !shouldCacheProbeResponse(http.StatusNotFound, http.Header{}) {
		t.Fatal("expected 404 probe response to be cacheable")
	}
	if shouldCacheProbeResponse(http.StatusTooManyRequests, http.Header{}) {
		t.Fatal("expected 429 probe response not to be cacheable")
	}
	if shouldCacheProbeResponse(http.StatusNotFound, http.Header{"Content-Length": []string{"8192"}}) {
		t.Fatal("expected large 404 response not to be cacheable")
	}
}

func responseWithBody(status int, body string) *http.Response {
	return &http.Response{
		StatusCode: status,
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		Body:       io.NopCloser(strings.NewReader(body)),
	}
}
