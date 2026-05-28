# RFC: Encore Web UI Monitoring Dashboard

## Status

Draft

## Summary

This RFC proposes a local Web UI and Admin API for Encore to monitor LLM proxy runtime behavior: latency, queue wait, upstream time, retry count, provider health, model selection, probe-cache effectiveness, and future model fallback decisions.

The dashboard is intended as a local operational console for understanding why requests are slow or failing without parsing logs manually.

## Goals

- Show real-time latency metrics:
  - total request duration
  - queue wait
  - upstream time
- Show retry behavior:
  - retry count
  - retry rate
  - retrying paths/models/providers
- Show provider state:
  - active providers
  - inflight generation requests
  - inflight metadata requests
  - error and cancellation rates
- Show model usage:
  - requested model
  - actual model
  - per-model latency and error rates
- Show probe cache behavior:
  - cache hits
  - cache hit rate
  - cached unsupported probe paths
- Prepare UI and data model for future model fallback:
  - fallback source model
  - fallback target model
  - fallback reason

## Non-Goals

- Public multi-user dashboard.
- Long-term historical storage.
- External alert delivery.
- Full provider/model routing editor in the first version.
- Prompt or response body inspection.
- Public network exposure by default.

## Background

Encore already emits request summary logs with fields such as:

```text
request_id
class
method
path
provider
model
status
duration_ms
queue_wait_ms
upstream_ms
retries
max_retries
canceled
cache_hit
```

These fields are useful, but logs are not enough for ongoing operation. The main questions operators need to answer are:

- Is latency caused by queueing or upstream model time?
- Is the provider healthy?
- Are retries increasing?
- Is a model unavailable?
- Is metadata probing being cached locally?
- Is `maxConcurrency` too low or too high?
- Should the proxy switch model/provider?

## High-Level Design

Encore should run three local servers:

```text
Encore Process
  ├── Anthropic proxy server   :9090
  ├── OpenAI proxy server      :9091
  └── Admin Web UI/API server  :9092
```

The Admin server exposes:

```text
GET  /                         Web UI
GET  /assets/*                 Static UI assets
GET  /admin/api/health
GET  /admin/api/metrics
GET  /admin/api/requests/recent
GET  /admin/api/providers
GET  /admin/api/models
POST /admin/api/reload
```

The first implementation should bind only to localhost:

```text
127.0.0.1:9092
```

## Configuration

Add an optional `admin` block:

```json
{
  "admin": {
    "enabled": true,
    "host": "127.0.0.1",
    "port": 9092,
    "recentRequests": 500,
    "metricsWindowSeconds": 900
  }
}
```

Defaults:

```text
enabled = true
host = 127.0.0.1
port = 9092
recentRequests = 500
metricsWindowSeconds = 900
```

The `admin` block must be optional to preserve compatibility with existing config files.

## Runtime Metrics Store

The Admin API should use an in-memory metrics store. It should not parse logs.

Proposed structure:

```go
type MetricsStore struct {
    mu sync.RWMutex

    StartedAt time.Time

    RecentRequests *RingBuffer[RequestRecord]

    ProviderStats map[string]*ProviderStats
    ModelStats    map[string]*ModelStats
}
```

Request record:

```go
type RequestRecord struct {
    RequestID   string    `json:"requestId"`
    StartedAt   time.Time `json:"startedAt"`
    Method      string    `json:"method"`
    Path        string    `json:"path"`
    Class       string    `json:"class"`

    Provider    string    `json:"provider"`
    Model       string    `json:"model"`

    Status      int       `json:"status"`
    DurationMS  int64     `json:"durationMs"`
    QueueWaitMS int64     `json:"queueWaitMs"`
    UpstreamMS  int64     `json:"upstreamMs"`
    Retries     int       `json:"retries"`

    Canceled    bool      `json:"canceled"`
    CacheHit    bool      `json:"cacheHit"`
    ErrorKind   string    `json:"errorKind,omitempty"`

    RequestedModel  string `json:"requestedModel,omitempty"`
    ActualModel     string `json:"actualModel,omitempty"`
    FallbackFrom    string `json:"fallbackFrom,omitempty"`
    FallbackTo      string `json:"fallbackTo,omitempty"`
    FallbackReason  string `json:"fallbackReason,omitempty"`
}
```

Provider stats:

```go
type ProviderStats struct {
    Name     string `json:"name"`
    Protocol string `json:"protocol"`
    Healthy  bool   `json:"healthy"`

    InflightGeneration int `json:"inflightGeneration"`
    InflightMetadata   int `json:"inflightMetadata"`

    TotalRequests int64 `json:"totalRequests"`
    Successes     int64 `json:"successes"`
    Errors        int64 `json:"errors"`
    Retries       int64 `json:"retries"`
    Canceled      int64 `json:"canceled"`
    CacheHits     int64 `json:"cacheHits"`

    AvgDurationMS  int64 `json:"avgDurationMs"`
    P50DurationMS  int64 `json:"p50DurationMs"`
    P95DurationMS  int64 `json:"p95DurationMs"`

    AvgQueueWaitMS int64 `json:"avgQueueWaitMs"`
    P95QueueWaitMS int64 `json:"p95QueueWaitMs"`

    AvgUpstreamMS  int64 `json:"avgUpstreamMs"`
    P95UpstreamMS  int64 `json:"p95UpstreamMs"`
}
```

Model stats:

```go
type ModelStats struct {
    Model    string `json:"model"`
    Provider string `json:"provider"`

    Requests  int64 `json:"requests"`
    Successes int64 `json:"successes"`
    Errors    int64 `json:"errors"`
    Retries   int64 `json:"retries"`

    AvgDurationMS int64 `json:"avgDurationMs"`
    P95DurationMS int64 `json:"p95DurationMs"`

    LastErrorKind string `json:"lastErrorKind,omitempty"`
}
```

## Request Lifecycle Integration

Today, request handling creates a `requestTrace` and logs a summary at the end.

The new flow should be:

```text
request start
  -> create requestTrace
  -> classify request
  -> check probe cache
  -> acquire concurrency slot
  -> upstream request / retry / future fallback
  -> pipe response
  -> metrics.Record(trace)
  -> log summary
```

`metrics.Record(trace)` should be called once per completed request, including canceled and cache-hit requests.

## Admin API

### `GET /admin/api/health`

Example:

```json
{
  "status": "ok",
  "version": "0.3.8",
  "uptimeSeconds": 3600,
  "providers": {
    "IdeaLab (Claude Protocol)": "healthy",
    "IdeaLab (OpenAI)": "healthy"
  }
}
```

### `GET /admin/api/metrics`

Example:

```json
{
  "windowSeconds": 900,
  "requests": {
    "total": 1234,
    "generation": 900,
    "metadata": 334,
    "retryRate": 0.02,
    "canceledRate": 0.01,
    "probeCacheHitRate": 0.82
  },
  "latency": {
    "durationP50Ms": 4200,
    "durationP95Ms": 18000,
    "queueP95Ms": 3000,
    "upstreamP95Ms": 9000
  },
  "providers": [],
  "models": []
}
```

### `GET /admin/api/requests/recent?limit=100`

Example:

```json
{
  "items": [
    {
      "requestId": "anthropic-44",
      "startedAt": "2026-05-08T17:12:00+08:00",
      "class": "generation",
      "method": "POST",
      "path": "/v1/messages",
      "provider": "IdeaLab (Claude Protocol)",
      "model": "pai/glm-5",
      "status": 200,
      "durationMs": 3088,
      "queueWaitMs": 0,
      "upstreamMs": 2827,
      "retries": 0,
      "canceled": false,
      "cacheHit": false
    }
  ]
}
```

### `GET /admin/api/providers`

Returns provider-level runtime state:

```json
{
  "items": [
    {
      "name": "IdeaLab (Claude Protocol)",
      "protocol": "anthropic",
      "healthy": true,
      "inflightGeneration": 1,
      "inflightMetadata": 0,
      "totalRequests": 900,
      "p95DurationMs": 18000,
      "p95QueueWaitMs": 3000,
      "retries": 12,
      "errors": 4
    }
  ]
}
```

### `GET /admin/api/models`

Returns model-level runtime state:

```json
{
  "items": [
    {
      "model": "pai/glm-5",
      "provider": "IdeaLab (Claude Protocol)",
      "requests": 700,
      "successes": 690,
      "errors": 10,
      "retries": 12,
      "p95DurationMs": 21000,
      "lastErrorKind": "rate_limited"
    }
  ]
}
```

## UI Design

The first version should be a single-page local dashboard.

Layout:

```text
┌──────────────────────────────────────────────┐
│ Encore Dashboard                             │
│ Running | uptime | active providers | reload │
├──────────────────────────────────────────────┤
│ KPI Cards                                    │
│ RPS | P95 Latency | P95 Queue | Retry Rate   │
├──────────────────────────────────────────────┤
│ Latency Chart                                │
│ duration / queue wait / upstream over time   │
├──────────────────────────────────────────────┤
│ Providers                                    │
│ provider | health | inflight | p95 | retries │
├──────────────────────────────────────────────┤
│ Models                                       │
│ model | provider | requests | p95 | errors   │
├──────────────────────────────────────────────┤
│ Recent Requests                              │
│ time | id | class | model | status | latency │
└──────────────────────────────────────────────┘
```

### Required UI Sections

#### Status Bar

Displays:

- process status
- uptime
- configured providers
- generation concurrency
- metadata concurrency

#### KPI Cards

Displays:

- total requests
- P95 duration
- P95 queue wait
- P95 upstream time
- retry rate
- canceled rate
- probe cache hit rate

#### Latency Chart

Shows over time:

- `duration_ms`
- `queue_wait_ms`
- `upstream_ms`

This chart answers whether slowness is caused by queueing or upstream latency.

#### Provider Table

Columns:

```text
provider | protocol | healthy | inflight | p95 duration | p95 queue | retries | errors
```

#### Model Table

Columns:

```text
model | provider | requests | p95 duration | retries | errors | last error
```

#### Recent Requests Table

Columns:

```text
time | request_id | class | model | status | duration | queue | upstream | retries | cache
```

Clicking a row expands request details.

## Real-Time Refresh

Initial implementation should use polling:

```text
GET /admin/api/metrics every 2s
GET /admin/api/requests/recent every 2s
```

SSE can be added later:

```text
GET /admin/api/events
```

WebSocket is not needed for the first version.

## Frontend Implementation

Use embedded static assets to keep Encore a single binary:

```text
internal/admin/
  server.go
  metrics.go
  ui/
    index.html
    app.js
    style.css
```

Recommended first version:

- plain HTML
- plain CSS
- plain JavaScript
- optional vendored chart library

Avoid a Node build pipeline in the initial version.

## Model Selection Observability

The dashboard should be designed for future adaptive model selection.

Fields reserved in `RequestRecord`:

```text
requestedModel
actualModel
fallbackFrom
fallbackTo
fallbackReason
```

Example UI display:

```text
requested: pai/glm-5
actual: qwen-max
fallback reason: model_unavailable
```

This does not require implementing model fallback in the first Web UI version, but the data model should not block it.

## Health States

Dashboard provider health can be derived from recent metrics:

```text
healthy
degraded
unhealthy
```

Suggested rules:

```text
retry_rate > 10%             -> degraded
canceled_rate > 20%          -> degraded
queue_p95 > 30s              -> degraded
provider_5xx_rate > 10%      -> degraded
generation_successes = 0     -> unhealthy
```

The dashboard top bar should show the most important reason:

```text
Encore: Degraded
Reason: generation queue p95 is 45s
```

## Security

Default behavior:

- bind only to `127.0.0.1`
- no prompt body in UI
- no response body in UI
- no API key in any Admin API response

If `admin.host` is configured to a non-local address, Encore should log a warning:

```text
Admin UI is listening on a non-local address. Do not expose it publicly.
```

Authentication is not required for localhost-only first version.

If public access is ever needed, it must require:

- token auth
- CORS restrictions
- request-body redaction
- provider API key redaction

## Privacy

The UI must not expose:

- prompt text
- response text
- tool result body
- API keys
- raw headers containing secrets

Allowed:

- method
- path
- provider
- model
- status
- latency metrics
- retry count
- fallback metadata
- cache-hit status

## Implementation Plan

### Phase 1: Metrics Store

- Add `internal/admin/metrics.go`.
- Add `RequestRecord`.
- Add provider/model aggregate stats.
- Add fixed-size ring buffer.
- Record metrics from request lifecycle.

### Phase 2: Admin API

- Add `internal/admin/server.go`.
- Implement:
  - `/admin/api/health`
  - `/admin/api/metrics`
  - `/admin/api/requests/recent`
  - `/admin/api/providers`
  - `/admin/api/models`
- Start Admin server from `StartServers`.

### Phase 3: Web UI

- Embed static assets.
- Add dashboard shell.
- Add KPI cards.
- Add provider table.
- Add model table.
- Add recent requests table.
- Add latency chart.

### Phase 4: Operations

- Add:
  - `POST /admin/api/reload`
  - `POST /admin/api/probe-cache/clear`
  - `POST /admin/api/metrics/reset`

Config reload may initially return:

```json
{
  "ok": false,
  "error": "reload is not implemented yet"
}
```

### Phase 5: Model Fallback Visibility

- Add requested/actual model fields.
- Show fallback count by model.
- Show fallback reasons.
- Show failed model candidates.

## Success Criteria

The Web UI should make the following questions answerable within 10 seconds:

- Is the proxy running?
- Is latency caused by queueing or upstream model time?
- Which provider is slow?
- Which model is slow or failing?
- Are retries abnormal?
- Are requests being canceled?
- Is probe cache working?
- Is `maxConcurrency` too low?
- Did a request fallback to another model?

## Open Questions

- Should metrics be process-lifetime only, or should Encore persist a small local history file?
- Should the Admin server be enabled by default?
- Should probe cache entries be visible and clearable in the UI?
- Should model fallback controls be read-only at first?
- Should request IDs be exposed back to clients via `X-Encore-Request-ID`?

## Recommended First Cut

Implement only:

- metrics store
- Admin JSON API
- static dashboard
- no config reload
- no model fallback editing
- localhost-only

This gives immediate operational value with low implementation risk.
