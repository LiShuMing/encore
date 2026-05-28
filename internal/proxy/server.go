package proxy

import (
	"bytes"
	"compress/flate"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/klauspost/compress/zstd"

	"github.com/jianzhoujz/encore/internal/config"
	"github.com/jianzhoujz/encore/internal/logger"
)

// Server is the local reverse-proxy that forwards requests to a single
// upstream provider and retries automatically on rate-limit or transient errors.
type Server struct {
	provider config.ProviderConfig
	config   *config.Config
	logger   *logger.Logger
	client   *http.Client
	limiter  providerLimiter
	probes   *probeCache
	metrics  *metricsStore

	// requestSeq is process-local and only used to make logs for concurrent
	// requests easy to correlate without pulling in a UUID dependency.
	requestSeq atomic.Uint64
}

type requestClass string

const (
	requestGeneration requestClass = "generation"
	requestMetadata   requestClass = "metadata"
)

type providerLimiter struct {
	generation chan struct{}
	metadata   chan struct{}
}

type requestTrace struct {
	id           string
	class        requestClass
	method       string
	path         string
	providerName string
	model        string
	start        time.Time
	queueWait    time.Duration
	upstreamTime time.Duration
	retries      int
	maxRetries   int
	statusCode   int
	canceled     bool
	cacheHit     bool
}

type probeCacheEntry struct {
	statusCode int
	expiresAt  time.Time
}

type probeCache struct {
	mu         sync.Mutex
	ttl        time.Duration
	maxEntries int
	entries    map[string]probeCacheEntry
}

const (
	defaultProbeCacheTTL        = 15 * time.Minute
	defaultProbeCacheMaxEntries = 256
	maxProbeCacheBodySize       = 4 * 1024
)

// NewServer creates a proxy Server bound to a specific upstream provider.
func NewServer(cfg *config.Config, provider config.ProviderConfig, log *logger.Logger) *Server {
	transport := &http.Transport{
		DialContext: (&net.Dialer{
			Timeout:   30 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		TLSHandshakeTimeout: 10 * time.Second,
		MaxIdleConns:        100,
		MaxIdleConnsPerHost: 32,
		IdleConnTimeout:     90 * time.Second,
		ForceAttemptHTTP2:   true,
	}

	return &Server{
		provider: provider,
		config:   cfg,
		logger:   log,
		client: &http.Client{
			Transport: transport,
		},
		limiter: newProviderLimiter(provider),
		probes:  newProbeCache(defaultProbeCacheTTL, defaultProbeCacheMaxEntries),
		metrics: newMetricsStore(defaultRecentRequestLimit),
	}
}

// Start begins listening and serving on the given address.
func (s *Server) Start(addr string) error {
	s.logger.Info("Starting Encore proxy server on %s (%s -> %s)",
		addr, s.provider.Name, s.provider.BaseURL)
	s.logger.Info("Retry policy: max %d retries, %dms interval",
		s.config.Retry.MaxRetries, s.config.Retry.RetryInterval)
	s.logger.Info("Concurrency policy: generation=%d metadata=%d",
		cap(s.limiter.generation), cap(s.limiter.metadata))

	mux := http.NewServeMux()
	mux.HandleFunc("/", s.handleRequest)

	return http.ListenAndServe(addr, mux)
}

// handleRequest dispatches incoming requests to the configured provider.
func (s *Server) handleRequest(w http.ResponseWriter, r *http.Request) {
	// Health-check probe (e.g. Claude Code sends HEAD / before connecting).
	if r.URL.Path == "/" {
		w.Header().Set("Content-Length", "0")
		w.WriteHeader(http.StatusOK)
		return
	}

	// Custom model list override — if the configured provider has a models file,
	// serve it directly instead of proxying upstream.
	if s.handleModels(w, r) {
		return
	}

	s.proxyWithRetry(w, r)
}

// proxyWithRetry forwards a request to the upstream provider, automatically
// retrying on 429 / 502 / 503 / 504 or network errors.
func (s *Server) proxyWithRetry(w http.ResponseWriter, r *http.Request) {
	trace := s.newRequestTrace(r)
	defer func() {
		s.metrics.record(trace, s.provider.Protocol)
		s.logRequestSummary(trace)
	}()

	// Buffer the body so we can replay it on retries.
	var bodyBytes []byte
	if r.Body != nil {
		var err error
		bodyBytes, err = io.ReadAll(r.Body)
		r.Body.Close()
		if err != nil {
			s.logger.Error("Failed to read request body: %s", err)
			http.Error(w, "failed to read request body", http.StatusInternalServerError)
			return
		}
	}

	s.logger.Info("request_id=%s -> %s %s class=%s provider=%s",
		trace.id, r.Method, r.URL.Path, trace.class, s.provider.Name)

	// Override model name if configured.
	bodyBytes = s.overrideModel(bodyBytes)
	trace.model = extractRequestModel(bodyBytes)

	upstreamURL := buildUpstreamURL(s.provider, r.URL.Path, r.URL.RawQuery)
	if len(bodyBytes) > 0 {
		s.logger.Debug("request_id=%s    Request body: %s", trace.id, truncateBody(bodyBytes, 1024))
	}

	headers := buildUpstreamHeaders(r.Header, s.provider)
	maxRetries := s.maxRetriesFor(r)
	trace.maxRetries = maxRetries
	cacheKey := s.probeCacheKey(r)
	if trace.class == requestMetadata {
		if statusCode, ok := s.probes.get(cacheKey); ok {
			trace.cacheHit = true
			trace.statusCode = statusCode
			s.logger.Info("request_id=%s probe_cache_hit method=%s path=%s status=%d",
				trace.id, r.Method, r.URL.RequestURI(), statusCode)
			writeProbeCacheResponse(w, statusCode)
			return
		}
	}

	release, queueWait, err := s.acquireSlot(r.Context(), trace.class)
	trace.queueWait = queueWait
	if err != nil {
		trace.canceled = true
		s.logger.Info("request_id=%s Request canceled while waiting for upstream slot: %s", trace.id, err)
		return
	}
	defer release()

	s.logger.Info("request_id=%s    Acquired upstream slot queue_wait_ms=%d", trace.id, trace.queueWait.Milliseconds())
	s.logger.Info("request_id=%s    Upstream: %s", trace.id, upstreamURL)
	resp, err := s.doWithRetry(r.Context(), r.Method, upstreamURL, bodyBytes, headers, trace)
	if err != nil {
		if isContextCanceled(r.Context(), err) {
			trace.canceled = true
			s.logger.Info("request_id=%s Client canceled request: %s", trace.id, err)
			return
		}
		s.logger.Error("request_id=%s Upstream request failed: %s", trace.id, err)
		http.Error(w, "upstream request failed after retries", http.StatusBadGateway)
		return
	}
	trace.statusCode = resp.StatusCode
	if trace.class == requestMetadata && shouldCacheProbeResponse(resp.StatusCode, resp.Header) {
		s.probes.set(cacheKey, resp.StatusCode)
	}

	s.logger.Info("request_id=%s <- %d %s", trace.id, resp.StatusCode, http.StatusText(resp.StatusCode))
	pipeResponse(w, resp)
}

// ---------------------------------------------------------------------------
// StartServers starts both OpenAI and Anthropic servers based on config.
// ---------------------------------------------------------------------------

type serverBinding struct {
	server *Server
	port   int
}

// StartServers starts all configured protocol servers.
func StartServers(cfg *config.Config, log *logger.Logger) error {
	var wg sync.WaitGroup
	var firstErr error
	var errMu sync.Mutex
	var servers []*Server
	var bindings []serverBinding

	addServer := func(protocol string, port int) {
		if port <= 0 {
			return
		}
		provider, ok := cfg.ActiveProvider(protocol)
		if !ok {
			log.Info("%s provider: (disabled)", protocol)
			return
		}
		srv := NewServer(cfg, provider, log)
		servers = append(servers, srv)
		bindings = append(bindings, serverBinding{server: srv, port: port})
	}

	addServer("openai", cfg.Server.OpenaiPort)
	addServer("anthropic", cfg.Server.AnthropicPort)

	startServer := func(srv *Server, port int) {
		defer wg.Done()
		addr := fmt.Sprintf("%s:%d", cfg.Server.Host, port)
		if err := srv.Start(addr); err != nil {
			errMu.Lock()
			if firstErr == nil {
				firstErr = err
			}
			errMu.Unlock()
		}
	}

	for _, binding := range bindings {
		wg.Add(1)
		go startServer(binding.server, binding.port)
	}
	if cfg.Admin.Enabled {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := newAdminServer(cfg.Admin, servers, log).Start(); err != nil {
				errMu.Lock()
				if firstErr == nil {
					firstErr = err
				}
				errMu.Unlock()
			}
		}()
	}

	wg.Wait()
	return firstErr
}

// ---------------------------------------------------------------------------
// Retry core
// ---------------------------------------------------------------------------

// doWithRetry performs an HTTP request with automatic retry on retryable status
// codes (429, 502, 503, 504) and network errors. On the last attempt it returns
// whatever response the server sent, even if the status is retryable.
func (s *Server) doWithRetry(ctx context.Context, method, url string, body []byte, headers http.Header, trace *requestTrace) (*http.Response, error) {
	retryInterval := time.Duration(s.config.Retry.RetryInterval) * time.Millisecond
	maxRetries := trace.maxRetries

	var lastErr error
	nextRetryDelay := retryInterval
	for attempt := 0; attempt <= maxRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if attempt > 0 {
			s.logger.Info("request_id=%s    Retrying in %v (attempt %d/%d)...", trace.id, nextRetryDelay, attempt, maxRetries)
			timer := time.NewTimer(nextRetryDelay)
			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
				return nil, ctx.Err()
			}
			nextRetryDelay = retryInterval
		}

		var bodyReader io.Reader
		if body != nil {
			bodyReader = bytes.NewReader(body)
		}

		req, err := http.NewRequestWithContext(ctx, method, url, bodyReader)
		if err != nil {
			return nil, fmt.Errorf("failed to create request: %w", err)
		}
		for key, values := range headers {
			for _, v := range values {
				req.Header.Add(key, v)
			}
		}

		attemptStart := time.Now()
		resp, err := s.client.Do(req)
		if err != nil {
			trace.upstreamTime += time.Since(attemptStart)
			lastErr = err
			s.logger.Error("request_id=%s Request failed: %s", trace.id, err)
			if isContextCanceled(ctx, err) {
				return nil, err
			}
			reason := fmt.Sprintf("request failed: %s", err)
			if attempt < maxRetries {
				trace.retries++
				nextRetryDelay = retryInterval
				s.notifyRetry(attempt+1, maxRetries, nextRetryDelay, reason)
				continue
			}
			s.notifyFailure(maxRetries, reason)
			return nil, fmt.Errorf("request failed after %d retries: %w", maxRetries, lastErr)
		}

		// Streaming responses (SSE) must not be buffered: doing so would defeat
		// the streaming behavior pipeResponse implements, and logging the body
		// is meaningless for an unbounded stream — worse, upstreams that
		// compress SSE with brotli/zstd would leak BEL/ESC bytes into the log
		// and ring the proxy terminal's bell on every request. Body-based
		// retry/error checks don't apply to SSE either.
		if isStreamingResponse(resp) {
			trace.upstreamTime += time.Since(attemptStart)
			s.logger.Info("request_id=%s    <- %d %s (streaming)", trace.id, resp.StatusCode, http.StatusText(resp.StatusCode))
			return resp, nil
		}

		// Non-streaming: read body once for logging and inspection. The
		// original (still-encoded) bytes are preserved on resp.Body so
		// pipeResponse forwards them verbatim to the client; a decoded copy
		// is used for our own logs and retry-detection logic so we never
		// blast raw gzip/deflate bytes (which contain BEL / ESC) to the
		// proxy's terminal.
		fullBody, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		resp.Body = io.NopCloser(bytes.NewReader(fullBody))
		trace.upstreamTime += time.Since(attemptStart)

		decodedBody := decodeBody(resp.Header, fullBody)
		bodyPreview := truncateBody(decodedBody, 200)

		if isRetryable(resp.StatusCode) {
			reason := retryableStatusReason(resp.StatusCode, bodyPreview)
			nextRetryDelay = retryDelay(resp.Header, retryInterval)
			if attempt >= maxRetries {
				s.notifyFailure(maxRetries, reason)
				s.logger.Info("request_id=%s    <- %d %s (body: %s)", trace.id, resp.StatusCode, http.StatusText(resp.StatusCode), bodyPreview)
				return resp, nil
			}
			s.logger.Info("request_id=%s    <- %d %s (body: %s)", trace.id, resp.StatusCode, http.StatusText(resp.StatusCode), bodyPreview)
			trace.retries++
			s.notifyRetry(attempt+1, maxRetries, nextRetryDelay, reason)
			resp.Body.Close()
			lastErr = fmt.Errorf("%s", reason)
			continue
		}

		// Check for errors masquerading as HTTP 200 (e.g. NVIDIA NIM returns
		// "rate limit exceeded" or "gateway timeout" as plain-text 200 responses).
		if resp.StatusCode == http.StatusOK {
			if retryable, errMsg := checkForMaskedError(resp, decodedBody); retryable {
				reason := fmt.Sprintf("masked 200 OK error: %s", errMsg)
				if attempt >= maxRetries {
					s.notifyFailure(maxRetries, reason)
					s.logger.Info("request_id=%s    <- 200 OK (masked error: %s, body: %s)", trace.id, truncateBody([]byte(errMsg), 200), bodyPreview)
					return resp, nil
				}
				s.logger.Info("request_id=%s    <- 200 OK (masked error: %s, body: %s)", trace.id, truncateBody([]byte(errMsg), 200), bodyPreview)
				trace.retries++
				s.notifyRetry(attempt+1, maxRetries, retryInterval, reason)
				resp.Body.Close()
				lastErr = fmt.Errorf("%s", reason)
				continue
			}
			s.logger.Info("request_id=%s    <- 200 OK (body: %s)", trace.id, bodyPreview)
			return resp, nil
		}

		// Check for rate-limit / server errors disguised as HTTP 400 (IdeaLab).
		// Reads the body to detect retryable patterns; if not retryable, the
		// response is passed through to the client unchanged.
		if resp.StatusCode == http.StatusBadRequest {
			if retryable, errMsg := checkFor400Error(resp, decodedBody); retryable {
				reason := fmt.Sprintf("retryable 400 Bad Request: %s", errMsg)
				if attempt >= maxRetries {
					s.notifyFailure(maxRetries, reason)
					s.logger.Info("request_id=%s    <- 400 Bad Request (retryable: %s, body: %s)", trace.id, truncateBody([]byte(errMsg), 200), bodyPreview)
					return resp, nil
				}
				s.logger.Info("request_id=%s    <- 400 Bad Request (retryable: %s, body: %s)", trace.id, truncateBody([]byte(errMsg), 200), bodyPreview)
				trace.retries++
				s.notifyRetry(attempt+1, maxRetries, retryInterval, reason)
				resp.Body.Close()
				lastErr = fmt.Errorf("%s", reason)
				continue
			}
			s.logger.Info("request_id=%s    <- 400 Bad Request (body: %s)", trace.id, bodyPreview)
			return resp, nil
		}

		// For all other status codes, log and return.
		s.logger.Info("request_id=%s    <- %d %s (body: %s)", trace.id, resp.StatusCode, http.StatusText(resp.StatusCode), bodyPreview)
		return resp, nil
	}

	return nil, lastErr
}

func (s *Server) maxRetriesFor(r *http.Request) int {
	maxRetries := s.config.Retry.MaxRetries
	if r.Method == http.MethodGet && !isModelGenerationPath(r.URL.Path) && maxRetries > 1 {
		return 1
	}
	return maxRetries
}

func newProbeCache(ttl time.Duration, maxEntries int) *probeCache {
	return &probeCache{
		ttl:        ttl,
		maxEntries: maxEntries,
		entries:    make(map[string]probeCacheEntry),
	}
}

func (c *probeCache) get(key string) (int, bool) {
	if key == "" {
		return 0, false
	}
	now := time.Now()
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, ok := c.entries[key]
	if !ok {
		return 0, false
	}
	if now.After(entry.expiresAt) {
		delete(c.entries, key)
		return 0, false
	}
	return entry.statusCode, true
}

func (c *probeCache) set(key string, statusCode int) {
	if key == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.entries) >= c.maxEntries {
		c.evictExpiredLocked(time.Now())
	}
	if len(c.entries) >= c.maxEntries {
		for existing := range c.entries {
			delete(c.entries, existing)
			break
		}
	}
	c.entries[key] = probeCacheEntry{
		statusCode: statusCode,
		expiresAt:  time.Now().Add(c.ttl),
	}
}

func (c *probeCache) evictExpiredLocked(now time.Time) {
	for key, entry := range c.entries {
		if now.After(entry.expiresAt) {
			delete(c.entries, key)
		}
	}
}

func (s *Server) probeCacheKey(r *http.Request) string {
	if classifyRequest(r) != requestMetadata {
		return ""
	}
	return s.provider.Name + "\x00" + r.Method + "\x00" + r.URL.Path + "\x00" + r.URL.RawQuery
}

func shouldCacheProbeResponse(statusCode int, headers http.Header) bool {
	switch statusCode {
	case http.StatusNotFound, http.StatusMethodNotAllowed, http.StatusNotImplemented:
	default:
		return false
	}
	if length := headers.Get("Content-Length"); length != "" {
		var n int64
		if _, err := fmt.Sscanf(length, "%d", &n); err == nil && n > maxProbeCacheBodySize {
			return false
		}
	}
	return true
}

func writeProbeCacheResponse(w http.ResponseWriter, statusCode int) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Encore-Cache", "negative-probe")
	w.WriteHeader(statusCode)
	_, _ = w.Write([]byte(`{"error":"unsupported probe endpoint"}`))
}

func isModelGenerationPath(path string) bool {
	return strings.Contains(path, "/messages") ||
		strings.Contains(path, "/chat/completions") ||
		strings.Contains(path, "/completions")
}

func classifyRequest(r *http.Request) requestClass {
	if r.Method == http.MethodGet && !isModelGenerationPath(r.URL.Path) {
		return requestMetadata
	}
	return requestGeneration
}

func newProviderLimiter(provider config.ProviderConfig) providerLimiter {
	maxGeneration := provider.MaxConcurrency
	if maxGeneration <= 0 {
		maxGeneration = 1
	}
	maxMetadata := provider.MetadataConcurrency
	if maxMetadata <= 0 {
		maxMetadata = 4
	}
	return providerLimiter{
		generation: make(chan struct{}, maxGeneration),
		metadata:   make(chan struct{}, maxMetadata),
	}
}

func (s *Server) acquireSlot(ctx context.Context, class requestClass) (func(), time.Duration, error) {
	sem := s.limiter.generation
	if class == requestMetadata {
		sem = s.limiter.metadata
	}

	start := time.Now()
	select {
	case sem <- struct{}{}:
		return func() { <-sem }, time.Since(start), nil
	case <-ctx.Done():
		return func() {}, time.Since(start), ctx.Err()
	}
}

func (s *Server) newRequestTrace(r *http.Request) *requestTrace {
	seq := s.requestSeq.Add(1)
	class := classifyRequest(r)
	return &requestTrace{
		id:           fmt.Sprintf("%s-%d", s.provider.Protocol, seq),
		class:        class,
		method:       r.Method,
		path:         r.URL.Path,
		providerName: s.provider.Name,
		start:        time.Now(),
	}
}

func (s *Server) logRequestSummary(trace *requestTrace) {
	status := "-"
	if trace.statusCode > 0 {
		status = fmt.Sprintf("%d", trace.statusCode)
	}
	s.logger.Info(
		"request_id=%s done class=%s method=%s path=%s provider=%s model=%s status=%s duration_ms=%d queue_wait_ms=%d upstream_ms=%d retries=%d max_retries=%d canceled=%t cache_hit=%t",
		trace.id,
		trace.class,
		trace.method,
		trace.path,
		trace.providerName,
		trace.model,
		status,
		time.Since(trace.start).Milliseconds(),
		trace.queueWait.Milliseconds(),
		trace.upstreamTime.Milliseconds(),
		trace.retries,
		trace.maxRetries,
		trace.canceled,
		trace.cacheHit,
	)
}

func extractRequestModel(body []byte) string {
	if len(body) == 0 {
		return ""
	}
	var obj map[string]json.RawMessage
	if json.Unmarshal(body, &obj) != nil {
		return ""
	}
	raw, ok := obj["model"]
	if !ok {
		return ""
	}
	var model string
	if json.Unmarshal(raw, &model) != nil {
		return ""
	}
	return model
}

func isContextCanceled(ctx context.Context, err error) bool {
	return ctx.Err() != nil ||
		errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded)
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

// buildUpstreamURL constructs the full upstream URL.
// For OpenAI protocol, strips the /v1 prefix (because baseUrl already includes it).
// For Anthropic protocol, appends the path as-is (baseUrl does not include /v1).
func buildUpstreamURL(provider config.ProviderConfig, path, rawQuery string) string {
	var upstreamPath string
	if provider.Protocol == "openai" {
		upstreamPath = strings.TrimPrefix(path, "/v1")
	} else {
		upstreamPath = path
	}
	u := strings.TrimSuffix(provider.BaseURL, "/") + upstreamPath
	if rawQuery != "" {
		u += "?" + rawQuery
	}
	return u
}

// overrideModel rewrites the "model" field in the request body JSON to the
// configured OverrideModel value. If OverrideModel is empty or the body is not
// valid JSON, the body is returned unchanged.
func (s *Server) overrideModel(body []byte) []byte {
	if s.provider.OverrideModel == "" || len(body) == 0 {
		return body
	}

	var obj map[string]json.RawMessage
	if err := json.Unmarshal(body, &obj); err != nil {
		return body
	}

	modelVal, err := json.Marshal(s.provider.OverrideModel)
	if err != nil {
		return body
	}
	obj["model"] = modelVal

	rewritten, err := json.Marshal(obj)
	if err != nil {
		return body
	}
	return rewritten
}

// buildUpstreamHeaders creates a header set suitable for the upstream request
// by copying the client headers (minus hop-by-hop and auth) and setting the
// correct auth header based on protocol.
func buildUpstreamHeaders(src http.Header, provider config.ProviderConfig) http.Header {
	skip := map[string]bool{
		"Connection":        true,
		"Keep-Alive":        true,
		"Transfer-Encoding": true,
		"Upgrade":           true,
		"Authorization":     true,
		"X-Api-Key":         true,
	}
	headers := make(http.Header)
	for key, values := range src {
		if skip[key] {
			continue
		}
		for _, v := range values {
			headers.Add(key, v)
		}
	}
	if provider.Protocol == "anthropic" {
		headers.Set("x-api-key", provider.APIKey)
	} else {
		headers.Set("Authorization", "Bearer "+provider.APIKey)
	}
	return headers
}

// pipeResponse writes the upstream HTTP response back to the client, handling
// both regular and streaming (SSE) responses.
func pipeResponse(w http.ResponseWriter, resp *http.Response) {
	defer resp.Body.Close()

	for key, values := range resp.Header {
		for _, v := range values {
			w.Header().Add(key, v)
		}
	}
	w.WriteHeader(resp.StatusCode)

	contentType := resp.Header.Get("Content-Type")
	if strings.Contains(contentType, "text/event-stream") {
		// Streaming — flush each chunk immediately.
		flusher, ok := w.(http.Flusher)
		if !ok {
			io.Copy(w, resp.Body)
			return
		}
		buf := make([]byte, 4096)
		for {
			n, err := resp.Body.Read(buf)
			if n > 0 {
				if _, writeErr := w.Write(buf[:n]); writeErr != nil {
					return
				}
				flusher.Flush()
			}
			if err != nil {
				break
			}
		}
	} else {
		io.Copy(w, resp.Body)
	}
}

// isRetryable returns true for HTTP status codes that warrant a retry.
func isRetryable(statusCode int) bool {
	switch statusCode {
	case http.StatusTooManyRequests,
		http.StatusBadGateway,
		http.StatusServiceUnavailable,
		http.StatusGatewayTimeout:
		return true
	}
	return false
}

func retryableStatusReason(statusCode int, bodyPreview string) string {
	reason := fmt.Sprintf("HTTP %d %s", statusCode, http.StatusText(statusCode))
	if bodyPreview == "" {
		return reason
	}
	return fmt.Sprintf("%s: %s", reason, bodyPreview)
}

func retryDelay(headers http.Header, fallback time.Duration) time.Duration {
	value := strings.TrimSpace(headers.Get("Retry-After"))
	if value == "" {
		return fallback
	}
	if seconds, err := time.ParseDuration(value + "s"); err == nil && seconds > 0 {
		return seconds
	}
	if retryAt, err := http.ParseTime(value); err == nil {
		delay := time.Until(retryAt)
		if delay > 0 {
			return delay
		}
	}
	return fallback
}

// truncateBody returns the body as a string, truncated to maxLen bytes with
// an ellipsis suffix if it exceeds that length. Control characters that would
// corrupt or hijack the terminal (BEL, ESC, CR, etc.) are replaced with '.'
// — anything reaching this function is destined for the proxy's stdout via
// the logger, and an unsanitized BEL alone is enough to ring the kitty/iTerm
// activity indicator. \t and \n are preserved for readability.
func truncateBody(body []byte, maxLen int) string {
	var s string
	if len(body) <= maxLen {
		s = string(body)
	} else {
		s = string(body[:maxLen]) + "...(truncated)"
	}
	return sanitizeForLog(s)
}

func sanitizeForLog(s string) string {
	return strings.Map(func(r rune) rune {
		if r == '\t' || r == '\n' {
			return r
		}
		if r < 0x20 || r == 0x7f || (r >= 0x80 && r <= 0x9f) {
			return '.'
		}
		return r
	}, s)
}

// isStreamingResponse reports whether the response body is an SSE stream that
// must be piped chunk-by-chunk rather than buffered.
func isStreamingResponse(resp *http.Response) bool {
	return strings.Contains(resp.Header.Get("Content-Type"), "text/event-stream")
}

// decodeBody returns the decompressed body for known Content-Encoding schemes
// (gzip, deflate, zstd). For empty/identity/unknown encodings, or on decode
// failure, the raw body is returned unchanged. The Go http.Transport only
// auto-decodes gzip when the caller did not set its own Accept-Encoding; since
// the proxy forwards the client's Accept-Encoding header verbatim, upstream
// responses stay encoded and we must decode here for logging and error
// inspection. zstd is needed for IdeaLab, which compresses error responses
// (including SSE-formatted error bodies returned with non-streaming
// Content-Type) with zstd.
func decodeBody(headers http.Header, body []byte) []byte {
	if len(body) == 0 {
		return body
	}
	switch strings.ToLower(strings.TrimSpace(headers.Get("Content-Encoding"))) {
	case "gzip":
		r, err := gzip.NewReader(bytes.NewReader(body))
		if err != nil {
			return body
		}
		defer r.Close()
		out, err := io.ReadAll(r)
		if err != nil {
			return body
		}
		return out
	case "deflate":
		r := flate.NewReader(bytes.NewReader(body))
		defer r.Close()
		out, err := io.ReadAll(r)
		if err != nil {
			return body
		}
		return out
	case "zstd":
		r, err := zstd.NewReader(bytes.NewReader(body))
		if err != nil {
			return body
		}
		defer r.Close()
		out, err := io.ReadAll(r)
		if err != nil {
			return body
		}
		return out
	default:
		return body
	}
}

func (s *Server) notifyRetry(retryAttempt, maxRetries int, retryInterval time.Duration, reason string) {
	sendTerminalNotification(fmt.Sprintf("Encore retry %d/%d in %s: %s", retryAttempt, maxRetries, retryInterval, reason))
}

func (s *Server) notifyFailure(maxRetries int, reason string) {
	sendTerminalNotification(fmt.Sprintf("Encore failed after %d retries: %s", maxRetries, reason))
}

func sendTerminalNotification(message string) {
	tty, err := os.OpenFile("/dev/tty", os.O_WRONLY, 0)
	if err != nil {
		return
	}
	defer tty.Close()

	notification := osc9NotificationSequence(message)
	if notification == "" {
		return
	}
	_, _ = tty.WriteString(notification)
}

func osc9NotificationSequence(message string) string {
	message = sanitizeNotificationMessage(message)
	if message == "" {
		return ""
	}
	return "\x1b]9;" + message + "\x07"
}

func sanitizeNotificationMessage(message string) string {
	message = strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f || (r >= 0x80 && r <= 0x9f) {
			return ' '
		}
		return r
	}, message)
	message = strings.Join(strings.Fields(message), " ")
	return truncateString(message, 180)
}

func truncateString(s string, maxRunes int) string {
	if maxRunes <= 0 {
		return ""
	}
	runes := []rune(s)
	if len(runes) <= maxRunes {
		return s
	}
	return string(runes[:maxRunes]) + "..."
}

// ---------------------------------------------------------------------------
// Masked-error detection (NVIDIA NIM workaround)
// ---------------------------------------------------------------------------
//
// Some providers (notably NVIDIA NIM) return errors — including rate-limit and
// gateway failures — as HTTP 200 with an error message in the body instead of
// using proper 4xx/5xx status codes. We detect these by inspecting the body of
// short, non-streaming 200 responses.

// retryableBodyPatterns are substrings that indicate the upstream returned a
// retryable error.
var retryableBodyPatterns = []string{
	"rate limit exceeded",
	"too many requests",
	"requests are being throttled",
	"throttled",
	"throttling",
	"upstream connect error",
	"gateway timeout",
	"internal server error",
	"service unavailable",
	"system capacity limits",
	"server busy",
	"模型提供方限流",
	"限流",
}

// maxMaskedErrorBodySize is the maximum response body size (in bytes) we will
// inspect for masked errors. Real AI completions are typically much larger, so
// a small cap avoids false positives and keeps the check lightweight.
const maxMaskedErrorBodySize = 1024

// maxRetryableErrorBodySize is the maximum error response body size (in bytes)
// we will inspect for retryable patterns in non-200 responses.
const maxRetryableErrorBodySize = 16 * 1024

// checkForMaskedError inspects the (already-decoded) body of an HTTP 200
// non-streaming response and reports whether it actually contains an error
// message. The caller is responsible for reading and decompressing the body.
func checkForMaskedError(resp *http.Response, bodyBytes []byte) (retryable bool, errMsg string) {
	// Only inspect non-streaming 200s.
	ct := resp.Header.Get("Content-Type")
	if strings.Contains(ct, "text/event-stream") {
		return false, ""
	}

	// If the body is larger than our cap, it's almost certainly a real
	// response, not a short error payload.
	if len(bodyBytes) > maxMaskedErrorBodySize {
		return false, ""
	}

	// Strategy 1: JSON with a top-level "error" key (and no "choices").
	var obj map[string]json.RawMessage
	if json.Unmarshal(bodyBytes, &obj) == nil {
		if _, hasChoices := obj["choices"]; hasChoices {
			return false, "" // legitimate completion response
		}
		if errRaw, hasErr := obj["error"]; hasErr {
			var errObj map[string]interface{}
			if json.Unmarshal(errRaw, &errObj) == nil {
				if msg, ok := errObj["message"].(string); ok && isRetryableMessage(msg) {
					return true, msg
				}
			}
			// "error" might be a plain string
			var errStr string
			if json.Unmarshal(errRaw, &errStr) == nil && isRetryableMessage(errStr) {
				return true, errStr
			}
		}
	}

	// Strategy 2: short plain-text body with a known error pattern.
	bodyStr := strings.TrimSpace(string(bodyBytes))
	if len(bodyStr) <= 512 && isRetryableMessage(bodyStr) {
		return true, bodyStr
	}

	return false, ""
}

// checkFor400Error inspects the (already-decoded) body of an HTTP 400 response
// and reports whether it's a retryable error (e.g. rate-limit from IdeaLab
// disguised as 400). Non-retryable 400s (bad request, invalid model, etc.)
// return false. The caller is responsible for reading and decompressing the body.
func checkFor400Error(resp *http.Response, bodyBytes []byte) (retryable bool, errMsg string) {
	ct := resp.Header.Get("Content-Type")
	if strings.Contains(ct, "text/event-stream") {
		return false, ""
	}

	if len(bodyBytes) > maxRetryableErrorBodySize {
		return false, ""
	}

	// Check JSON error bodies for retryable patterns.
	var bodyJSON interface{}
	if json.Unmarshal(bodyBytes, &bodyJSON) == nil {
		if msg, ok := findRetryableMessage(bodyJSON, 4); ok {
			return true, msg
		}
	}

	// Check plain-text body.
	bodyStr := strings.TrimSpace(string(bodyBytes))
	if len(bodyStr) <= 512 && isRetryableMessage(bodyStr) {
		return true, bodyStr
	}

	return false, ""
}

// isRetryableMessage returns true if the message contains any of the known
// retryable error patterns (case-insensitive).
func isRetryableMessage(msg string) bool {
	lower := strings.ToLower(msg)
	for _, pat := range retryableBodyPatterns {
		if strings.Contains(lower, pat) {
			return true
		}
	}
	return false
}

// findRetryableMessage walks decoded JSON and returns the first string value
// that contains a retryable error pattern. Some gateways put provider errors in
// fields such as "detailMessage" as an escaped JSON string, so string values
// that look like JSON are decoded and checked recursively.
func findRetryableMessage(value interface{}, depth int) (string, bool) {
	if depth <= 0 {
		return "", false
	}

	switch v := value.(type) {
	case string:
		if isRetryableMessage(v) {
			return v, true
		}
		trimmed := strings.TrimSpace(v)
		if len(trimmed) == 0 || (trimmed[0] != '{' && trimmed[0] != '[') {
			return "", false
		}
		var nested interface{}
		if json.Unmarshal([]byte(trimmed), &nested) != nil {
			return "", false
		}
		return findRetryableMessage(nested, depth-1)
	case map[string]interface{}:
		for _, nested := range v {
			if msg, ok := findRetryableMessage(nested, depth-1); ok {
				return msg, true
			}
		}
	case []interface{}:
		for _, nested := range v {
			if msg, ok := findRetryableMessage(nested, depth-1); ok {
				return msg, true
			}
		}
	}

	return "", false
}
