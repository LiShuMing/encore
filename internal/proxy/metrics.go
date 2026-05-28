package proxy

import (
	"math"
	"sort"
	"sync"
	"time"
)

const defaultRecentRequestLimit = 500

type metricsStore struct {
	mu sync.RWMutex

	// limit caps both the recent-record ring and the per-provider /
	// per-model latency series so a long-running proxy doesn't grow its
	// metrics memory linearly with request count.
	limit     int
	startedAt time.Time
	recent    *requestRing
	providers map[string]*providerMetrics
	models    map[string]*modelMetrics
}

type requestRecord struct {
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
}

type providerMetrics struct {
	Name     string
	Protocol string

	TotalRequests int64
	Successes     int64
	Errors        int64
	Retries       int64
	Canceled      int64
	CacheHits     int64

	// Latency series are bounded ring buffers; counters above are cumulative.
	Durations *int64Ring
	QueueWait *int64Ring
	Upstream  *int64Ring
}

type modelMetrics struct {
	Model    string
	Provider string

	Requests  int64
	Successes int64
	Errors    int64
	Retries   int64

	Durations *int64Ring
}

// int64Ring is a fixed-capacity ring buffer of int64 samples used for latency
// percentiles. Not safe for concurrent use; callers serialize access via
// metricsStore.mu.
type int64Ring struct {
	items []int64
	next  int
	full  bool
}

func newInt64Ring(limit int) *int64Ring {
	if limit <= 0 {
		limit = defaultRecentRequestLimit
	}
	return &int64Ring{items: make([]int64, 0, limit)}
}

func (r *int64Ring) add(value int64) {
	if cap(r.items) == 0 {
		return
	}
	if len(r.items) < cap(r.items) {
		r.items = append(r.items, value)
		return
	}
	r.items[r.next] = value
	r.next = (r.next + 1) % cap(r.items)
	r.full = true
}

func (r *int64Ring) snapshot() []int64 {
	if r == nil || len(r.items) == 0 {
		return nil
	}
	out := make([]int64, 0, len(r.items))
	if r.full {
		out = append(out, r.items[r.next:]...)
		out = append(out, r.items[:r.next]...)
	} else {
		out = append(out, r.items...)
	}
	return out
}

// requestRing is a fixed-capacity ring of completed request records. Not safe
// for concurrent use; callers serialize access via metricsStore.mu (writers
// take Lock, readers take RLock — RLock is sufficient because add() always
// runs under the write lock).
type requestRing struct {
	items []requestRecord
	next  int
	full  bool
}

func newMetricsStore(limit int) *metricsStore {
	if limit <= 0 {
		limit = defaultRecentRequestLimit
	}
	return &metricsStore{
		limit:     limit,
		startedAt: time.Now(),
		recent:    newRequestRing(limit),
		providers: make(map[string]*providerMetrics),
		models:    make(map[string]*modelMetrics),
	}
}

func newRequestRing(limit int) *requestRing {
	return &requestRing{items: make([]requestRecord, 0, limit)}
}

func (r *requestRing) add(record requestRecord) {
	if cap(r.items) == 0 {
		return
	}
	if len(r.items) < cap(r.items) {
		r.items = append(r.items, record)
		return
	}
	r.items[r.next] = record
	r.next = (r.next + 1) % cap(r.items)
	r.full = true
}

func (r *requestRing) list(limit int) []requestRecord {
	if limit <= 0 || limit > len(r.items) {
		limit = len(r.items)
	}
	ordered := make([]requestRecord, 0, len(r.items))
	if r.full {
		ordered = append(ordered, r.items[r.next:]...)
		ordered = append(ordered, r.items[:r.next]...)
	} else {
		ordered = append(ordered, r.items...)
	}
	if limit < len(ordered) {
		ordered = ordered[len(ordered)-limit:]
	}
	out := make([]requestRecord, len(ordered))
	copy(out, ordered)
	return out
}

func (m *metricsStore) record(trace *requestTrace, protocol string) {
	if trace == nil {
		return
	}

	record := requestRecord{
		RequestID:   trace.id,
		StartedAt:   trace.start,
		Method:      trace.method,
		Path:        trace.path,
		Class:       string(trace.class),
		Provider:    trace.providerName,
		Model:       trace.model,
		Status:      trace.statusCode,
		DurationMS:  time.Since(trace.start).Milliseconds(),
		QueueWaitMS: trace.queueWait.Milliseconds(),
		UpstreamMS:  trace.upstreamTime.Milliseconds(),
		Retries:     trace.retries,
		Canceled:    trace.canceled,
		CacheHit:    trace.cacheHit,
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	m.recent.add(record)

	provider := m.providers[trace.providerName]
	if provider == nil {
		provider = &providerMetrics{
			Name:      trace.providerName,
			Protocol:  protocol,
			Durations: newInt64Ring(m.limit),
			QueueWait: newInt64Ring(m.limit),
			Upstream:  newInt64Ring(m.limit),
		}
		m.providers[trace.providerName] = provider
	}
	provider.record(record)

	if trace.model != "" {
		modelKey := trace.providerName + "\x00" + trace.model
		model := m.models[modelKey]
		if model == nil {
			model = &modelMetrics{
				Model:     trace.model,
				Provider:  trace.providerName,
				Durations: newInt64Ring(m.limit),
			}
			m.models[modelKey] = model
		}
		model.record(record)
	}
}

func (m *metricsStore) recentRequests(limit int) []requestRecord {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.recent.list(limit)
}

func (m *metricsStore) providerSnapshot(name string) (providerMetricsSnapshot, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	provider := m.providers[name]
	if provider == nil {
		return providerMetricsSnapshot{}, false
	}
	return provider.snapshot(), true
}

func (m *metricsStore) providerSnapshots() []providerMetricsSnapshot {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]providerMetricsSnapshot, 0, len(m.providers))
	for _, provider := range m.providers {
		out = append(out, provider.snapshot())
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].Name < out[j].Name
	})
	return out
}

func (m *metricsStore) modelSnapshot(providerName, modelName string) (modelMetricsSnapshot, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	model := m.models[providerName+"\x00"+modelName]
	if model == nil {
		return modelMetricsSnapshot{}, false
	}
	return model.snapshot(), true
}

func (m *metricsStore) modelSnapshots() []modelMetricsSnapshot {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]modelMetricsSnapshot, 0, len(m.models))
	for _, model := range m.models {
		out = append(out, model.snapshot())
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Provider == out[j].Provider {
			return out[i].Model < out[j].Model
		}
		return out[i].Provider < out[j].Provider
	})
	return out
}

func (p *providerMetrics) record(record requestRecord) {
	p.TotalRequests++
	if record.Status >= 200 && record.Status < 400 {
		p.Successes++
	} else if record.Status > 0 || record.Canceled {
		p.Errors++
	}
	p.Retries += int64(record.Retries)
	if record.Canceled {
		p.Canceled++
	}
	if record.CacheHit {
		p.CacheHits++
	}
	p.Durations.add(record.DurationMS)
	p.QueueWait.add(record.QueueWaitMS)
	p.Upstream.add(record.UpstreamMS)
}

func (m *modelMetrics) record(record requestRecord) {
	m.Requests++
	if record.Status >= 200 && record.Status < 400 {
		m.Successes++
	} else if record.Status > 0 || record.Canceled {
		m.Errors++
	}
	m.Retries += int64(record.Retries)
	m.Durations.add(record.DurationMS)
}

type providerMetricsSnapshot struct {
	Name               string `json:"name"`
	Protocol           string `json:"protocol"`
	InflightGeneration int    `json:"inflightGeneration"`
	InflightMetadata   int    `json:"inflightMetadata"`
	GenerationCapacity int    `json:"generationCapacity"`
	MetadataCapacity   int    `json:"metadataCapacity"`
	TotalRequests      int64  `json:"totalRequests"`
	Successes          int64  `json:"successes"`
	Errors             int64  `json:"errors"`
	Retries            int64  `json:"retries"`
	Canceled           int64  `json:"canceled"`
	CacheHits          int64  `json:"cacheHits"`
	AvgDurationMS      int64  `json:"avgDurationMs"`
	P50DurationMS      int64  `json:"p50DurationMs"`
	P95DurationMS      int64  `json:"p95DurationMs"`
	AvgQueueWaitMS     int64  `json:"avgQueueWaitMs"`
	P95QueueWaitMS     int64  `json:"p95QueueWaitMs"`
	AvgUpstreamMS      int64  `json:"avgUpstreamMs"`
	P95UpstreamMS      int64  `json:"p95UpstreamMs"`
}

type modelMetricsSnapshot struct {
	Model         string `json:"model"`
	Provider      string `json:"provider"`
	Requests      int64  `json:"requests"`
	Successes     int64  `json:"successes"`
	Errors        int64  `json:"errors"`
	Retries       int64  `json:"retries"`
	AvgDurationMS int64  `json:"avgDurationMs"`
	P95DurationMS int64  `json:"p95DurationMs"`
}

func (p *providerMetrics) snapshot() providerMetricsSnapshot {
	durations := p.Durations.snapshot()
	queues := p.QueueWait.snapshot()
	upstreams := p.Upstream.snapshot()
	return providerMetricsSnapshot{
		Name:           p.Name,
		Protocol:       p.Protocol,
		TotalRequests:  p.TotalRequests,
		Successes:      p.Successes,
		Errors:         p.Errors,
		Retries:        p.Retries,
		Canceled:       p.Canceled,
		CacheHits:      p.CacheHits,
		AvgDurationMS:  avgInt64(durations),
		P50DurationMS:  percentileInt64(durations, 0.50),
		P95DurationMS:  percentileInt64(durations, 0.95),
		AvgQueueWaitMS: avgInt64(queues),
		P95QueueWaitMS: percentileInt64(queues, 0.95),
		AvgUpstreamMS:  avgInt64(upstreams),
		P95UpstreamMS:  percentileInt64(upstreams, 0.95),
	}
}

func (m *modelMetrics) snapshot() modelMetricsSnapshot {
	durations := m.Durations.snapshot()
	return modelMetricsSnapshot{
		Model:         m.Model,
		Provider:      m.Provider,
		Requests:      m.Requests,
		Successes:     m.Successes,
		Errors:        m.Errors,
		Retries:       m.Retries,
		AvgDurationMS: avgInt64(durations),
		P95DurationMS: percentileInt64(durations, 0.95),
	}
}

func avgInt64(values []int64) int64 {
	if len(values) == 0 {
		return 0
	}
	var sum int64
	for _, value := range values {
		sum += value
	}
	return sum / int64(len(values))
}

func percentileInt64(values []int64, percentile float64) int64 {
	if len(values) == 0 {
		return 0
	}
	sorted := append([]int64(nil), values...)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i] < sorted[j]
	})
	if percentile <= 0 {
		return sorted[0]
	}
	if percentile >= 1 {
		return sorted[len(sorted)-1]
	}
	idx := int(math.Ceil(float64(len(sorted))*percentile)) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}
