package starrocks

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iter"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/shenzichao/jaeger-starrocks-adapter/internal/proto/storagev2"
	"github.com/shenzichao/jaeger-starrocks-adapter/internal/storage/api/depstore"
	"github.com/shenzichao/jaeger-starrocks-adapter/internal/storage/api/tracestore"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
)

// Store is the StarRocks-backed implementation of the tracestore and depstore
// seams. A Store without a database never acknowledges writes.
type Store struct {
	config     Config
	database   string
	db         *sql.DB
	httpClient *http.Client
	rejected   uint64 // count of spans rejected for invalid IDs (full metrics export is T08)
	tagAllow   map[string]bool
	// T08 stream-load counters (accessed atomically).
	slAttempts  uint64
	slRetries   uint64
	slFailed    uint64
	slPermanent uint64

	writeQueue chan writeRequest
	writeStop  chan struct{}
	writeDone  sync.WaitGroup
	closeOnce  sync.Once
}

type writeRequest struct {
	ctx       context.Context
	tenant    string
	traces    ptrace.Traces
	spanCount int
	byteCount int
	result    chan error
}

// StreamLoadStats is a T08 observability snapshot: total attempts, retries,
// permanent failures, and terminal failures (after all retry attempts).
type StreamLoadStats struct {
	Attempts  uint64
	Retries   uint64
	Failed    uint64
	Permanent uint64
}

// StreamLoadStats returns a snapshot of the counters (T08).
func (s *Store) StreamLoadStats() StreamLoadStats {
	return StreamLoadStats{
		Attempts:  atomic.LoadUint64(&s.slAttempts),
		Retries:   atomic.LoadUint64(&s.slRetries),
		Failed:    atomic.LoadUint64(&s.slFailed),
		Permanent: atomic.LoadUint64(&s.slPermanent),
	}
}

// NewStore opens a connection to StarRocks, runs migrations, and returns a
// persisting store. It returns an error if StarRocks is unreachable.
func NewStore(ctx context.Context, cfg Config) (*Store, error) {
	cfg.applyDefaults()
	dbName := cfg.Database
	if dbName == "" {
		dbName = defaultDatabase
	}
	db, err := NewDB(ctx, cfg)
	if err != nil {
		return nil, err
	}
	if !cfg.SkipMigrate {
		if err := Migrate(ctx, db); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("migrate: %w", err)
		}
	}
	timeout := time.Duration(cfg.WriteRequestTimeoutMS) * time.Millisecond
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	workerCount := cfg.WriteMaxConcurrency
	if workerCount <= 0 {
		workerCount = 4
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	if cfg.StarRocksTLSEnabled {
		tlsConfig, err := starRocksTLSConfig(cfg)
		if err != nil {
			_ = db.Close()
			return nil, err
		}
		transport.TLSClientConfig = tlsConfig
	}
	allowedRedirectHosts := redirectHostSet(cfg)
	maxRedirects := cfg.StreamLoadMaxRedirects
	if maxRedirects <= 0 {
		maxRedirects = 5
	}
	store := &Store{
		config:     cfg,
		database:   dbName,
		db:         db,
		tagAllow:   buildTagAllow(cfg.TagAllowlist),
		writeQueue: make(chan writeRequest, workerCount*64),
		writeStop:  make(chan struct{}),
		httpClient: &http.Client{
			Timeout:   timeout,
			Transport: transport,
			CheckRedirect: func(req *http.Request, via []*http.Request) error {
				if len(via) > maxRedirects {
					return fmt.Errorf("stream load redirect limit exceeded: %d", maxRedirects)
				}
				if !redirectTargetAllowed(req.URL.Hostname(), allowedRedirectHosts) {
					return fmt.Errorf("stream load redirect target %q is not allowlisted", req.URL.Hostname())
				}
				expectedScheme := "http"
				if cfg.StarRocksTLSEnabled {
					expectedScheme = "https"
				}
				if req.URL.Scheme != expectedScheme {
					return fmt.Errorf("stream load redirect changed scheme to %q", req.URL.Scheme)
				}
				req.SetBasicAuth(cfg.User, cfg.Password)
				req.Header.Set("format", "json")
				req.Header.Set("strip_outer_array", "true")
				req.Header.Set("Expect", "100-continue")
				return nil
			},
		},
	}
	for range workerCount {
		store.writeDone.Add(1)
		go store.runWriteWorker()
	}
	return store, nil
}

func (s *Store) Close() {
	s.closeOnce.Do(func() {
		if s.writeStop != nil {
			close(s.writeStop)
			s.writeDone.Wait()
		}
		if s.db != nil {
			_ = s.db.Close()
		}
	})
}

// RejectedSpans reports how many spans were rejected for invalid IDs. Full
// Prometheus export lands in T08.
func (s *Store) RejectedSpans() uint64 { return atomic.LoadUint64(&s.rejected) }

// ---------- Write ----------

func (s *Store) WriteTraces(ctx context.Context, td ptrace.Traces) error {
	if s.db == nil {
		return tracestore.ErrUnavailable
	}
	if err := validateTraces(td); err != nil {
		atomic.AddUint64(&s.rejected, 1)
		return err
	}
	if td.SpanCount() == 0 {
		return nil
	}
	encoded, err := ptraceotlp.NewExportRequestFromTraces(td).MarshalProto()
	if err != nil {
		return fmt.Errorf("measure OTLP batch: %w", err)
	}
	req := writeRequest{
		ctx:       ctx,
		tenant:    tenantFromContext(ctx),
		traces:    td,
		spanCount: td.SpanCount(),
		byteCount: len(encoded),
		result:    make(chan error, 1),
	}
	select {
	case s.writeQueue <- req:
	case <-ctx.Done():
		return ctx.Err()
	case <-s.writeStop:
		return tracestore.ErrUnavailable
	}
	select {
	case err := <-req.result:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-s.writeStop:
		return tracestore.ErrUnavailable
	}
}

func (s *Store) writeTracesNow(ctx context.Context, td ptrace.Traces, tenant string) error {
	spanRows, indexRows := mapTracesToRows(td, tenant)
	if len(spanRows) == 0 {
		return nil
	}
	if err := s.streamLoad(ctx, "jaeger_spans", spanRows); err != nil {
		return fmt.Errorf("write spans: %w", err)
	}
	if len(indexRows) > 0 {
		if err := s.upsertTraceIndex(ctx, indexRows); err != nil {
			return fmt.Errorf("write trace index: %w", err)
		}
	}
	if tagRows := mapTracesToTagRows(td, tenant, s.tagAllow); len(tagRows) > 0 {
		if err := s.streamLoad(ctx, "jaeger_tags", tagRows); err != nil {
			return fmt.Errorf("write tags: %w", err)
		}
	}
	if catRows := mapTracesToCatalogRows(td, tenant); len(catRows) > 0 {
		if err := s.streamLoad(ctx, "jaeger_service_ops", catRows); err != nil {
			return fmt.Errorf("write catalog: %w", err)
		}
	}
	return nil
}

func (s *Store) runWriteWorker() {
	defer s.writeDone.Done()
	maxSpans := s.config.WriteBatchMaxSpans
	if maxSpans <= 0 {
		maxSpans = 1000
	}
	maxBytes := s.config.WriteBatchMaxBytes
	if maxBytes <= 0 {
		maxBytes = 8 * 1024 * 1024
	}
	flushEvery := time.Duration(s.config.WriteFlushIntervalMS) * time.Millisecond
	if flushEvery <= 0 {
		flushEvery = time.Second
	}
	timeout := time.Duration(s.config.WriteRequestTimeoutMS) * time.Millisecond
	if timeout <= 0 {
		timeout = 30 * time.Second
	}

	var (
		pending    []writeRequest
		combined   = ptrace.NewTraces()
		tenant     string
		spanCount  int
		byteCount  int
		timer      = time.NewTimer(time.Hour)
		timerArmed bool
	)
	if !timer.Stop() {
		<-timer.C
	}
	defer timer.Stop()

	flush := func() {
		if len(pending) == 0 {
			return
		}
		if timerArmed && !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timerArmed = false
		batchCtx, cancel := context.WithTimeout(context.Background(), timeout)
		err := s.writeTracesNow(batchCtx, combined, tenant)
		cancel()
		for _, req := range pending {
			req.result <- err
		}
		pending = nil
		combined = ptrace.NewTraces()
		tenant = ""
		spanCount = 0
		byteCount = 0
	}

	for {
		select {
		case req := <-s.writeQueue:
			if err := req.ctx.Err(); err != nil {
				req.result <- err
				continue
			}
			if len(pending) > 0 && (req.tenant != tenant ||
				spanCount+req.spanCount > maxSpans ||
				byteCount+req.byteCount > maxBytes) {
				flush()
			}
			if len(pending) == 0 {
				tenant = req.tenant
				timer.Reset(flushEvery)
				timerArmed = true
			}
			appendTraces(combined, req.traces)
			pending = append(pending, req)
			spanCount += req.spanCount
			byteCount += req.byteCount
			if spanCount >= maxSpans || byteCount >= maxBytes {
				flush()
			}
		case <-timer.C:
			timerArmed = false
			flush()
		case <-s.writeStop:
			flush()
			return
		}
	}
}

func appendTraces(dst, src ptrace.Traces) {
	for i := 0; i < src.ResourceSpans().Len(); i++ {
		src.ResourceSpans().At(i).CopyTo(dst.ResourceSpans().AppendEmpty())
	}
}

// upsertTraceIndex derives every touched trace/day from the authoritative span
// table after the span load succeeds. It therefore preserves whole-trace
// min/max time and the full service set across retried and out-of-order writes.
func (s *Store) upsertTraceIndex(ctx context.Context, touched []map[string]any) error {
	if len(touched) == 0 {
		return nil
	}
	where, args := touchedTraceDaysPredicate(touched)
	if err := s.waitForTouchedTraceDays(ctx, where, args, len(touched)); err != nil {
		return err
	}
	query := `
INSERT INTO jaeger_trace_index
  (tenant_id, trace_id_hi, trace_id_lo, span_day, start_time_unix_nano, end_time_unix_nano, service_names)
SELECT tenant_id, trace_id_hi, trace_id_lo, span_day,
       MIN(start_time_unix_nano),
       MAX(start_time_unix_nano + duration_nano),
       parse_json(concat('[', group_concat(DISTINCT substring(json_string(json_array(service_name)), 2, length(json_string(json_array(service_name))) - 2)), ']'))
FROM jaeger_spans
WHERE ` + where + `
GROUP BY tenant_id, trace_id_hi, trace_id_lo, span_day`
	if _, err := s.db.ExecContext(ctx, query, args...); err != nil {
		return fmt.Errorf("%w: aggregate touched trace index rows: %v", tracestore.ErrUnavailable, err)
	}
	return nil
}

func touchedTraceDaysPredicate(touched []map[string]any) (string, []any) {
	var where strings.Builder
	args := make([]any, 0, len(touched)*4)
	for i, row := range touched {
		if i > 0 {
			where.WriteString(" OR ")
		}
		where.WriteString("(tenant_id = ? AND trace_id_hi = ? AND trace_id_lo = ? AND span_day = ?)")
		args = append(args, row["tenant_id"], row["trace_id_hi"], row["trace_id_lo"], row["span_day"])
	}
	return where.String(), args
}

func (s *Store) waitForTouchedTraceDays(ctx context.Context, where string, args []any, expected int) error {
	query := `
SELECT COUNT(*) FROM (
  SELECT tenant_id, trace_id_hi, trace_id_lo, span_day
  FROM jaeger_spans
  WHERE ` + where + `
  GROUP BY tenant_id, trace_id_hi, trace_id_lo, span_day
) visible_trace_days`
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		var visible int
		if err := s.db.QueryRowContext(ctx, query, args...).Scan(&visible); err != nil {
			return fmt.Errorf("%w: verify span publication: %v", tracestore.ErrUnavailable, err)
		}
		if visible >= expected {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%w: spans were accepted but not queryable before timeout: %v",
				tracestore.ErrUnavailable, ctx.Err())
		case <-ticker.C:
		}
	}
}

// validateTraces rejects spans with a zero trace ID or span ID. Duplicate span
// IDs within a trace are accepted (PK upsert, last wins) per the OTel SHOULD.
func validateTraces(td ptrace.Traces) error {
	for i := 0; i < td.ResourceSpans().Len(); i++ {
		rs := td.ResourceSpans().At(i)
		for j := 0; j < rs.ScopeSpans().Len(); j++ {
			spans := rs.ScopeSpans().At(j).Spans()
			for k := 0; k < spans.Len(); k++ {
				span := spans.At(k)
				if span.TraceID().IsEmpty() || span.SpanID().IsEmpty() {
					return tracestore.ErrInvalidSpan
				}
			}
		}
	}
	return nil
}

func (s *Store) streamLoad(ctx context.Context, table string, rows []map[string]any) error {
	batches, err := marshalStreamLoadBatches(
		rows,
		s.config.WriteBatchMaxSpans,
		s.config.WriteBatchMaxBytes,
	)
	if err != nil {
		return fmt.Errorf("marshal rows: %w", err)
	}
	for _, body := range batches {
		if err := s.streamLoadBatch(ctx, table, body); err != nil {
			return err
		}
	}
	return nil
}

func marshalStreamLoadBatches(rows []map[string]any, maxRows, maxBytes int) ([][]byte, error) {
	if len(rows) == 0 {
		return nil, nil
	}
	if maxRows <= 0 {
		maxRows = len(rows)
	}
	if maxBytes <= 0 {
		maxBytes = int(^uint(0) >> 1)
	}

	var (
		batches [][]byte
		batch   = make([]json.RawMessage, 0, min(len(rows), maxRows))
		size    = 2 // JSON array brackets
	)
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		body, err := json.Marshal(batch)
		if err != nil {
			return err
		}
		batches = append(batches, body)
		batch = make([]json.RawMessage, 0, min(len(rows), maxRows))
		size = 2
		return nil
	}

	for _, row := range rows {
		encoded, err := json.Marshal(row)
		if err != nil {
			return nil, err
		}
		addedBytes := len(encoded)
		if len(batch) > 0 {
			addedBytes++ // comma
		}
		if len(batch) > 0 && (len(batch) >= maxRows || size+addedBytes > maxBytes) {
			if err := flush(); err != nil {
				return nil, err
			}
			addedBytes = len(encoded)
		}
		batch = append(batch, encoded)
		size += addedBytes
	}
	if err := flush(); err != nil {
		return nil, err
	}
	return batches, nil
}

func (s *Store) streamLoadBatch(ctx context.Context, table string, body []byte) error {
	attempts := s.config.WriteMaxAttempts
	if attempts <= 0 {
		attempts = 1
	}
	backoff := time.Duration(s.config.WriteBackoffBaseMS) * time.Millisecond
	if backoff <= 0 {
		backoff = 100 * time.Millisecond
	}

	var lastErr error
	for attempt := 1; attempt <= attempts; attempt++ {
		atomic.AddUint64(&s.slAttempts, 1)
		lastErr = s.streamLoadOnce(ctx, table, body)
		if lastErr == nil {
			return nil
		}
		if !isTransientStreamLoadError(lastErr) {
			atomic.AddUint64(&s.slPermanent, 1)
			if errors.Is(lastErr, tracestore.ErrPermissionDenied) || errors.Is(lastErr, tracestore.ErrRejected) {
				return lastErr
			}
			return fmt.Errorf("%w: %v", tracestore.ErrRejected, lastErr)
		}
		if attempt == attempts {
			break
		}
		atomic.AddUint64(&s.slRetries, 1)
		// Exponential backoff with a cap; respect ctx cancellation.
		wait := backoff * (1 << (attempt - 1))
		if wait > 5*time.Second {
			wait = 5 * time.Second
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(wait):
		}
	}
	atomic.AddUint64(&s.slFailed, 1)
	return fmt.Errorf("%w: %v", tracestore.ErrUnavailable, lastErr)
}

// streamLoadOnce performs one Stream Load HTTP PUT with 307-redirect handling
// and returns success or a classified error. streamLoadError.transient marks
// retryable failures; other errors are permanent.
func (s *Store) streamLoadOnce(ctx context.Context, table string, body []byte) error {
	scheme := "http"
	if s.config.StarRocksTLSEnabled {
		scheme = "https"
	}
	url := fmt.Sprintf("%s://%s:%d/api/%s/%s/_stream_load", scheme,
		s.config.Host, s.config.HTTPPort, s.database, table)
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("format", "json")
	req.Header.Set("strip_outer_array", "true")
	req.Header.Set("Expect", "100-continue")
	req.SetBasicAuth(s.config.User, s.config.Password)
	// Ensure the body can be replayed on 307 (net/http does this automatically
	// only for GetBody-capable readers).
	req.GetBody = func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(body)), nil
	}

	resp, err := s.httpClient.Do(req)
	if err != nil {
		// Network errors (timeouts, DNS, refused, EOF mid-response) are all
		// transient — recover after retry once the downstream comes back.
		return &streamLoadError{transient: true, err: fmt.Errorf("stream load %s: %w", table, err)}
	}
	defer resp.Body.Close()
	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return &streamLoadError{transient: false, err: fmt.Errorf("%w: stream load %s: auth %d: %s", tracestore.ErrPermissionDenied, table, resp.StatusCode, string(respBody))}
	}
	if resp.StatusCode == http.StatusBadRequest {
		return &streamLoadError{transient: false, err: fmt.Errorf("%w: stream load %s: bad request: %s", tracestore.ErrRejected, table, string(respBody))}
	}
	if resp.StatusCode >= 500 || resp.StatusCode == http.StatusRequestTimeout || resp.StatusCode == http.StatusTooManyRequests {
		return &streamLoadError{transient: true, err: fmt.Errorf("stream load %s: status %d: %s", table, resp.StatusCode, string(respBody))}
	}
	if resp.StatusCode >= 300 {
		return &streamLoadError{transient: false, err: fmt.Errorf("stream load %s: status %d: %s", table, resp.StatusCode, string(respBody))}
	}
	var slr streamLoadResponse
	if err := json.Unmarshal(respBody, &slr); err != nil {
		return &streamLoadError{
			transient: true,
			err:       fmt.Errorf("stream load %s: invalid success response: %w", table, err),
		}
	}
	switch slr.Status {
	case "Success", "Publish Timeout":
		return nil
	case "Label Already Exists":
		// Deterministic PK upsert makes this a no-op; count as success.
		return nil
	}
	return classifyStreamLoadStatus(table, slr)
}

func redirectHostSet(cfg Config) map[string]struct{} {
	allowed := map[string]struct{}{
		normalizeRedirectHost(cfg.Host): {},
	}
	for _, host := range cfg.StreamLoadRedirectHosts {
		host = normalizeRedirectHost(host)
		if host != "" {
			allowed[host] = struct{}{}
		}
	}
	return allowed
}

func redirectTargetAllowed(target string, allowed map[string]struct{}) bool {
	target = normalizeRedirectHost(target)
	if _, ok := allowed[target]; ok {
		return true
	}
	return false
}

func normalizeRedirectHost(host string) string {
	return strings.TrimSuffix(strings.ToLower(strings.TrimSpace(host)), ".")
}

func classifyStreamLoadStatus(table string, slr streamLoadResponse) error {
	msg := strings.ToLower(slr.Message)
	transient := false
	if strings.Contains(msg, "timeout") || strings.Contains(msg, "backend") || strings.Contains(msg, "too many") || strings.Contains(msg, "busy") {
		transient = true
	}
	return &streamLoadError{transient: transient, err: fmt.Errorf("stream load %s: status=%s msg=%s", table, slr.Status, slr.Message)}
}

type streamLoadError struct {
	transient bool
	err       error
}

func (e *streamLoadError) Error() string { return e.err.Error() }
func (e *streamLoadError) Unwrap() error { return e.err }

func isTransientStreamLoadError(err error) bool {
	var sle *streamLoadError
	if errors.As(err, &sle) {
		return sle.transient
	}
	return false
}

type streamLoadResponse struct {
	Status  string `json:"Status"`
	Message string `json:"Message"`
}

// ErrIndexInconsistent is returned by GetTraces when the trace index points at
// days for a trace but no spans are found in the authoritative span table,
// indicating a corrupt/stale index. It is a diagnosable result, not a silent
// incomplete trace.
var ErrIndexInconsistent = errors.New("starrocks: trace index inconsistent with span table")

// RebuildTraceIndex reconstructs jaeger_trace_index rows for a tenant and time
// range from the authoritative jaeger_spans table, aggregating min start, max
// end, and the distinct service set per (tenant, trace, day). Idempotent:
// re-running produces the same rows via PK upsert.
func RebuildTraceIndex(ctx context.Context, db *sql.DB, tenant string, startUnixNano, endUnixNano int64) error {
	if db == nil {
		return tracestore.ErrUnavailable
	}
	_, err := db.ExecContext(ctx, `
INSERT INTO jaeger_trace_index (tenant_id, trace_id_hi, trace_id_lo, span_day, start_time_unix_nano, end_time_unix_nano, service_names)
SELECT tenant_id, trace_id_hi, trace_id_lo, span_day,
       MIN(start_time_unix_nano),
       MAX(start_time_unix_nano + duration_nano),
       parse_json(concat('[', group_concat(DISTINCT substring(json_string(json_array(service_name)), 2, length(json_string(json_array(service_name))) - 2)), ']'))
FROM jaeger_spans
WHERE tenant_id = ? AND start_time_unix_nano >= ? AND start_time_unix_nano <= ?
GROUP BY tenant_id, trace_id_hi, trace_id_lo, span_day`,
		tenant, startUnixNano, endUnixNano)
	if err != nil {
		return fmt.Errorf("rebuild trace index: %w", err)
	}
	return nil
}

// ---------- Read ----------

func (s *Store) GetTraces(ctx context.Context, params ...tracestore.GetTraceParams) iter.Seq2[[]ptrace.Traces, error] {
	return func(yield func([]ptrace.Traces, error) bool) {
		if s.db == nil {
			yield(nil, tracestore.ErrUnavailable)
			return
		}
		tenant := tenantFromContext(ctx)
		for _, p := range params {
			td, err := s.readTrace(ctx, p.TraceID, tenant)
			if err != nil {
				if !yield(nil, err) {
					return
				}
				continue
			}
			if td.SpanCount() > 0 {
				if !yield([]ptrace.Traces{td}, nil) {
					return
				}
			}
		}
	}
}

func (s *Store) readTrace(ctx context.Context, traceID pcommon.TraceID, tenant string) (ptrace.Traces, error) {
	hi, lo := traceIDToHiLo(traceID)

	dayRows, err := s.db.QueryContext(ctx,
		"SELECT span_day FROM jaeger_trace_index WHERE tenant_id = ? AND trace_id_hi = ? AND trace_id_lo = ?",
		tenant, hi, lo)
	if err != nil {
		return ptrace.NewTraces(), fmt.Errorf("query trace index: %w", err)
	}
	var days []string
	for dayRows.Next() {
		var d time.Time
		if err := dayRows.Scan(&d); err != nil {
			_ = dayRows.Close()
			return ptrace.NewTraces(), err
		}
		days = append(days, d.UTC().Format("2006-01-02"))
	}
	if err := dayRows.Err(); err != nil {
		_ = dayRows.Close()
		return ptrace.NewTraces(), err
	}
	_ = dayRows.Close()
	if len(days) == 0 {
		return ptrace.NewTraces(), nil
	}

	args := []any{tenant, hi, lo}
	for _, d := range days {
		args = append(args, d)
	}
	query := fmt.Sprintf(
		"SELECT span_id, parent_span_id, start_time_unix_nano, duration_nano, service_name, operation_name, span_kind, status_code, status_message, trace_state, flags, resource_attrs, span_attrs, events, links, scope_name, scope_version FROM jaeger_spans WHERE tenant_id = ? AND trace_id_hi = ? AND trace_id_lo = ? AND span_day IN (%s) ORDER BY start_time_unix_nano",
		placeholders(len(days)))

	spanRows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return ptrace.NewTraces(), fmt.Errorf("query spans: %w", err)
	}
	defer spanRows.Close()

	td := ptrace.NewTraces()
	// A span may have rows on multiple partitions when it was re-written across
	// day boundaries (span_day is part of the PK). Dedup by span_id and keep
	// the most recent row (highest start_time_unix_nano) — the tail-most upsert.
	type latest struct {
		startNano int64
		render    func()
	}
	latestBy := map[int64]latest{}
	for spanRows.Next() {
		var spanID, parentID, startNano, durNano int64
		var svc, op, statusMsg, traceState, scopeName, scopeVersion string
		var kind, statusCode, flags int
		var resourceAttrs, spanAttrs, eventsJSON, linksJSON string
		if err := spanRows.Scan(&spanID, &parentID, &startNano, &durNano, &svc, &op, &kind, &statusCode, &statusMsg, &traceState, &flags, &resourceAttrs, &spanAttrs, &eventsJSON, &linksJSON, &scopeName, &scopeVersion); err != nil {
			return ptrace.NewTraces(), err
		}
		if prev, ok := latestBy[spanID]; ok && prev.startNano >= startNano {
			continue
		}
		sID, pID, sNano, dNano := spanID, parentID, startNano, durNano
		svcCap, opCap, statusMsgCap, traceStateCap := svc, op, statusMsg, traceState
		scopeNameCap, scopeVersionCap := scopeName, scopeVersion
		kindCap, statusCodeCap, flagsCap := kind, statusCode, flags
		resAttrCap, spanAttrCap, evJSONCap, lnJSONCap := resourceAttrs, spanAttrs, eventsJSON, linksJSON
		latestBy[spanID] = latest{startNano: sNano, render: func() {
			// One ResourceSpans per span preserves resource/scope fidelity exactly.
			rs := td.ResourceSpans().AppendEmpty()
			typedInterfaceToMap(jsonToMap([]byte(resAttrCap)), rs.Resource().Attributes())
			if svcCap != "" {
				rs.Resource().Attributes().PutStr("service.name", svcCap)
			}
			ss := rs.ScopeSpans().AppendEmpty()
			ss.Scope().SetName(scopeNameCap)
			ss.Scope().SetVersion(scopeVersionCap)
			span := ss.Spans().AppendEmpty()
			span.SetTraceID(traceID)
			span.SetSpanID(int64ToSpanID(sID))
			if pID != 0 {
				span.SetParentSpanID(int64ToSpanID(pID))
			}
			span.SetStartTimestamp(pcommon.NewTimestampFromTime(time.Unix(0, sNano)))
			span.SetEndTimestamp(pcommon.NewTimestampFromTime(time.Unix(0, sNano+dNano)))
			span.SetName(opCap)
			span.SetKind(ptrace.SpanKind(kindCap))
			span.Status().SetCode(ptrace.StatusCode(statusCodeCap))
			span.Status().SetMessage(statusMsgCap)
			span.TraceState().FromRaw(traceStateCap)
			span.SetFlags(uint32(flagsCap))
			typedInterfaceToMap(jsonToMap([]byte(spanAttrCap)), span.Attributes())
			_ = jsonToEvents([]byte(evJSONCap), span.Events())
			_ = jsonToLinks([]byte(lnJSONCap), span.Links())
		}}
	}
	// Materialize in ascending start-time order for stable output.
	ids := make([]int64, 0, len(latestBy))
	for id := range latestBy {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return latestBy[ids[i]].startNano < latestBy[ids[j]].startNano })
	for _, id := range ids {
		latestBy[id].render()
	}
	if err := spanRows.Err(); err != nil {
		return ptrace.NewTraces(), err
	}
	if td.SpanCount() == 0 {
		// Index pointed at days for this trace but no spans were found: the
		// trace index is inconsistent with the authoritative span table. Return
		// a diagnosable error rather than a silently incomplete (empty) trace.
		return ptrace.NewTraces(), ErrIndexInconsistent
	}
	return td, nil
}

// ---------- Not yet implemented (later tickets) ----------

func (s *Store) GetServices(ctx context.Context) ([]string, error) {
	if s.db == nil {
		return nil, tracestore.ErrUnavailable
	}
	tenant := tenantFromContext(ctx)
	rows, err := s.db.QueryContext(ctx,
		"SELECT DISTINCT service_name FROM jaeger_service_ops WHERE tenant_id = ? ORDER BY service_name",
		tenant)
	if err != nil {
		return nil, fmt.Errorf("get services: %w", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var svc string
		if err := rows.Scan(&svc); err != nil {
			return nil, err
		}
		out = append(out, svc)
	}
	return out, rows.Err()
}

func (s *Store) GetOperations(ctx context.Context, q tracestore.OperationQueryParams) ([]tracestore.Operation, error) {
	if s.db == nil {
		return nil, tracestore.ErrUnavailable
	}
	tenant := tenantFromContext(ctx)
	var sb strings.Builder
	sb.WriteString("SELECT DISTINCT operation_name, span_kind FROM jaeger_service_ops WHERE tenant_id = ?")
	args := []any{tenant}
	if q.ServiceName != "" {
		sb.WriteString(" AND service_name = ?")
		args = append(args, q.ServiceName)
	}
	if q.SpanKind != "" {
		sb.WriteString(" AND span_kind = ?")
		args = append(args, spanKindStringToInt(q.SpanKind))
	}
	sb.WriteString(" ORDER BY operation_name, span_kind")

	rows, err := s.db.QueryContext(ctx, sb.String(), args...)
	if err != nil {
		return nil, fmt.Errorf("get operations: %w", err)
	}
	defer rows.Close()
	var out []tracestore.Operation
	for rows.Next() {
		var name string
		var kind int
		if err := rows.Scan(&name, &kind); err != nil {
			return nil, err
		}
		out = append(out, tracestore.Operation{Name: name, SpanKind: spanKindIntToString(kind)})
	}
	return out, rows.Err()
}

func (s *Store) FindTraces(ctx context.Context, q tracestore.TraceQueryParams) iter.Seq2[[]ptrace.Traces, error] {
	return func(yield func([]ptrace.Traces, error) bool) {
		ids, err := s.findTraceIDs(ctx, q)
		if err != nil {
			yield(nil, err)
			return
		}
		tenant := tenantFromContext(ctx)
		var batch []ptrace.Traces
		for _, f := range ids {
			td, err := s.readTrace(ctx, f.TraceID, tenant)
			if err != nil {
				yield(nil, err)
				return
			}
			if td.SpanCount() > 0 {
				batch = append(batch, td)
			}
		}
		if len(batch) > 0 {
			yield(batch, nil)
		}
	}
}

func (s *Store) FindTraceIDs(ctx context.Context, q tracestore.TraceQueryParams) iter.Seq2[[]tracestore.FoundTraceID, error] {
	return func(yield func([]tracestore.FoundTraceID, error) bool) {
		ids, err := s.findTraceIDs(ctx, q)
		if err != nil {
			yield(nil, err)
			return
		}
		if len(ids) > 0 {
			yield(ids, nil)
		}
	}
}

// findTraceIDs first obtains distinct IDs using span-level filters, then joins
// the trace index for whole-trace time bounds, ordering, and limit.
func (s *Store) findTraceIDs(ctx context.Context, q tracestore.TraceQueryParams) ([]tracestore.FoundTraceID, error) {
	if s.db == nil {
		return nil, tracestore.ErrUnavailable
	}
	tenant := tenantFromContext(ctx)
	query, args := buildFindTraceIDsQuery(tenant, q)

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("find traces: %w", err)
	}
	defer rows.Close()
	var out []tracestore.FoundTraceID
	for rows.Next() {
		var hi, lo, startNano, endNano int64
		if err := rows.Scan(&hi, &lo, &startNano, &endNano); err != nil {
			return nil, err
		}
		out = append(out, tracestore.FoundTraceID{
			TraceID: hiLoToTraceID(hi, lo),
			Start:   time.Unix(0, startNano),
			End:     time.Unix(0, endNano),
		})
	}
	return out, rows.Err()
}

func buildFindTraceIDsQuery(tenant string, q tracestore.TraceQueryParams) (string, []any) {
	limit := q.SearchDepth
	if limit <= 0 {
		limit = 100
	}
	if limit > 1000 {
		limit = 1000
	}

	var matches strings.Builder
	matches.WriteString("SELECT DISTINCT s.tenant_id, s.trace_id_hi, s.trace_id_lo FROM jaeger_spans s")

	args := []any{}
	tagArgs, tagJoin := tagAndJoin(tenant, q.Attributes)
	if tagJoin != "" {
		matches.WriteString(" ")
		matches.WriteString(tagJoin)
		args = append(args, tagArgs...)
	}
	matches.WriteString(" WHERE s.tenant_id = ?")
	args = append(args, tenant)
	if q.ServiceName != "" {
		matches.WriteString(" AND s.service_name = ?")
		args = append(args, q.ServiceName)
	}
	if q.OperationName != "" {
		matches.WriteString(" AND s.operation_name = ?")
		args = append(args, q.OperationName)
	}
	if q.DurationMin > 0 {
		matches.WriteString(" AND s.duration_nano >= ?")
		args = append(args, q.DurationMin.Nanoseconds())
	}
	if q.DurationMax > 0 {
		matches.WriteString(" AND s.duration_nano <= ?")
		args = append(args, q.DurationMax.Nanoseconds())
	}

	var query strings.Builder
	query.WriteString(`
SELECT m.trace_id_hi, m.trace_id_lo,
       MIN(i.start_time_unix_nano) AS trace_start,
       MAX(i.end_time_unix_nano) AS trace_end
FROM (`)
	query.WriteString(matches.String())
	query.WriteString(`) m
INNER JOIN jaeger_trace_index i
  ON i.tenant_id = m.tenant_id
 AND i.trace_id_hi = m.trace_id_hi
 AND i.trace_id_lo = m.trace_id_lo
GROUP BY m.trace_id_hi, m.trace_id_lo`)
	if !q.StartTimeMin.IsZero() || !q.StartTimeMax.IsZero() {
		query.WriteString(" HAVING 1=1")
		if !q.StartTimeMin.IsZero() {
			query.WriteString(" AND trace_start >= ?")
			args = append(args, q.StartTimeMin.UnixNano())
		}
		if !q.StartTimeMax.IsZero() {
			query.WriteString(" AND trace_start <= ?")
			args = append(args, q.StartTimeMax.UnixNano())
		}
	}
	query.WriteString(" ORDER BY trace_start DESC LIMIT ?")
	args = append(args, limit)
	return query.String(), args
}

func (s *Store) GetDependencies(ctx context.Context, q depstore.QueryParameters) ([]*storagev2.Dependency, error) {
	if s.db == nil {
		return nil, tracestore.ErrUnavailable
	}
	tenant := tenantFromContext(ctx)
	rows, err := s.db.QueryContext(ctx,
		`SELECT parent_service, child_service, SUM(call_count) AS total
		 FROM jaeger_dependencies_hourly
		 WHERE tenant_id = ? AND hour_bucket >= ? AND hour_bucket <= ?
		 GROUP BY parent_service, child_service
		 ORDER BY parent_service, child_service`,
		tenant, q.StartTime, q.EndTime)
	if err != nil {
		return nil, fmt.Errorf("get dependencies: %w", err)
	}
	defer rows.Close()
	var out []*storagev2.Dependency
	for rows.Next() {
		var parent, child string
		var count uint64
		if err := rows.Scan(&parent, &child, &count); err != nil {
			return nil, err
		}
		out = append(out, &storagev2.Dependency{
			Parent:    parent,
			Child:     child,
			CallCount: count,
			Source:    "jaeger",
		})
	}
	return out, rows.Err()
}

// ---------- mapping ----------

func mapTracesToRows(td ptrace.Traces, tenant string) (spans []map[string]any, index []map[string]any) {
	indexKeys := make(map[string]struct{})
	for i := 0; i < td.ResourceSpans().Len(); i++ {
		rs := td.ResourceSpans().At(i)
		svc := serviceName(rs.Resource().Attributes())
		resourceAttrs := mapToTypedInterface(rs.Resource().Attributes())
		for j := 0; j < rs.ScopeSpans().Len(); j++ {
			ss := rs.ScopeSpans().At(j)
			scopeName := ss.Scope().Name()
			scopeVersion := ss.Scope().Version()
			for k := 0; k < ss.Spans().Len(); k++ {
				span := ss.Spans().At(k)
				hi, lo := traceIDToHiLo(span.TraceID())
				startNano := span.StartTimestamp().AsTime().UnixNano()
				endNano := span.EndTimestamp().AsTime().UnixNano()
				dur := endNano - startNano
				if dur < 0 {
					dur = 0
				}
				day := span.StartTimestamp().AsTime().UTC().Format("2006-01-02")
				spans = append(spans, map[string]any{
					"span_day":             day,
					"tenant_id":            tenant,
					"trace_id_hi":          hi,
					"trace_id_lo":          lo,
					"span_id":              spanIDToInt64(span.SpanID()),
					"parent_span_id":       parentSpanIDInt(span),
					"start_time_unix_nano": startNano,
					"duration_nano":        dur,
					"service_name":         svc,
					"operation_name":       span.Name(),
					"span_kind":            int(span.Kind()),
					"status_code":          int(span.Status().Code()),
					"status_message":       span.Status().Message(),
					"trace_state":          span.TraceState().AsRaw(),
					"flags":                int(span.Flags()),
					"resource_attrs":       resourceAttrs,
					"span_attrs":           mapToTypedInterface(span.Attributes()),
					"events":               eventsToRaw(span.Events()),
					"links":                linksToRaw(span.Links()),
					"scope_name":           scopeName,
					"scope_version":        scopeVersion,
				})
				indexKey := fmt.Sprintf("%s\x00%d\x00%d\x00%s", tenant, hi, lo, day)
				if _, seen := indexKeys[indexKey]; !seen {
					indexKeys[indexKey] = struct{}{}
					index = append(index, map[string]any{
						"tenant_id":   tenant,
						"trace_id_hi": hi,
						"trace_id_lo": lo,
						"span_day":    day,
					})
				}
			}
		}
	}
	return spans, index
}

func parentSpanIDInt(span ptrace.Span) int64 {
	if psid := span.ParentSpanID(); !psid.IsEmpty() {
		return spanIDToInt64(psid)
	}
	return 0
}

func serviceName(attrs pcommon.Map) string {
	if v, ok := attrs.Get("service.name"); ok {
		return v.Str()
	}
	return ""
}

// ---------- fidelity converters (type-preserving) ----------
// pcommon.Map.AsRaw/FromRaw is not lossless through JSON (numbers decode as
// float64, collapsing Int to Double), so we tag each value with its OTLP
// ValueType and reconstruct the exact type on read.

func mapToTypedInterface(m pcommon.Map) map[string]any {
	out := make(map[string]any, m.Len())
	m.Range(func(k string, v pcommon.Value) bool {
		out[k] = valueToTyped(v)
		return true
	})
	return out
}

func typedInterfaceToMap(in map[string]any, dest pcommon.Map) {
	for k, v := range in {
		typedToValue(v, dest.PutEmpty(k))
	}
}

func valueToTyped(v pcommon.Value) any {
	switch v.Type() {
	case pcommon.ValueTypeStr:
		return map[string]any{"t": "str", "v": v.Str()}
	case pcommon.ValueTypeInt:
		return map[string]any{"t": "int", "v": v.Int()}
	case pcommon.ValueTypeDouble:
		return map[string]any{"t": "double", "v": v.Double()}
	case pcommon.ValueTypeBool:
		return map[string]any{"t": "bool", "v": v.Bool()}
	case pcommon.ValueTypeBytes:
		return map[string]any{"t": "bytes", "v": hex.EncodeToString(v.Bytes().AsRaw())}
	case pcommon.ValueTypeMap:
		return map[string]any{"t": "map", "v": mapToTypedInterface(v.Map())}
	case pcommon.ValueTypeSlice:
		return map[string]any{"t": "slice", "v": sliceToTypedInterface(v.Slice())}
	}
	return nil
}

func typedToValue(in any, v pcommon.Value) {
	m, ok := in.(map[string]any)
	if !ok {
		return
	}
	t, _ := m["t"].(string)
	switch t {
	case "str":
		if s, ok := m["v"].(string); ok {
			v.SetStr(s)
		}
	case "int":
		v.SetInt(toInt64(m["v"]))
	case "double":
		switch d := m["v"].(type) {
		case json.Number:
			value, err := d.Float64()
			if err == nil {
				v.SetDouble(value)
			}
		case float64:
			v.SetDouble(d)
		}
	case "bool":
		if b, ok := m["v"].(bool); ok {
			v.SetBool(b)
		}
	case "bytes":
		if s, ok := m["v"].(string); ok {
			if b, err := hex.DecodeString(s); err == nil {
				v.SetEmptyBytes().FromRaw(b)
			}
		}
	case "map":
		if mm, ok := m["v"].(map[string]any); ok {
			typedInterfaceToMap(mm, v.SetEmptyMap())
		}
	case "slice":
		if arr, ok := m["v"].([]any); ok {
			s := v.SetEmptySlice()
			for _, item := range arr {
				typedToValue(item, s.AppendEmpty())
			}
		}
	}
}

func sliceToTypedInterface(s pcommon.Slice) []any {
	out := make([]any, s.Len())
	for i := 0; i < s.Len(); i++ {
		out[i] = valueToTyped(s.At(i))
	}
	return out
}

func eventsToRaw(es ptrace.SpanEventSlice) []map[string]any {
	out := make([]map[string]any, 0, es.Len())
	for i := 0; i < es.Len(); i++ {
		e := es.At(i)
		out = append(out, map[string]any{
			"name":                     e.Name(),
			"timestamp_unix_nano":      e.Timestamp().AsTime().UnixNano(),
			"attributes":               mapToTypedInterface(e.Attributes()),
			"dropped_attributes_count": e.DroppedAttributesCount(),
		})
	}
	return out
}

func jsonToEvents(raw []byte, es ptrace.SpanEventSlice) error {
	if len(raw) == 0 {
		return nil
	}
	var arr []map[string]any
	if err := decodeJSON(raw, &arr); err != nil {
		return err
	}
	for _, m := range arr {
		e := es.AppendEmpty()
		if v, ok := m["name"].(string); ok {
			e.SetName(v)
		}
		if ts, ok := m["timestamp_unix_nano"]; ok {
			e.SetTimestamp(pcommon.NewTimestampFromTime(time.Unix(0, toInt64(ts))))
		}
		if v, ok := m["attributes"].(map[string]any); ok {
			typedInterfaceToMap(v, e.Attributes())
		}
		if v, ok := m["dropped_attributes_count"]; ok {
			e.SetDroppedAttributesCount(uint32(toInt64(v)))
		}
	}
	return nil
}

func linksToRaw(ls ptrace.SpanLinkSlice) []map[string]any {
	out := make([]map[string]any, 0, ls.Len())
	for i := 0; i < ls.Len(); i++ {
		l := ls.At(i)
		lTid := l.TraceID()
		lSid := l.SpanID()
		out = append(out, map[string]any{
			"trace_id":                 hex.EncodeToString(lTid[:]),
			"span_id":                  hex.EncodeToString(lSid[:]),
			"trace_state":              l.TraceState().AsRaw(),
			"attributes":               mapToTypedInterface(l.Attributes()),
			"dropped_attributes_count": l.DroppedAttributesCount(),
			"flags":                    int(l.Flags()),
		})
	}
	return out
}

func jsonToLinks(raw []byte, ls ptrace.SpanLinkSlice) error {
	if len(raw) == 0 {
		return nil
	}
	var arr []map[string]any
	if err := decodeJSON(raw, &arr); err != nil {
		return err
	}
	for _, m := range arr {
		l := ls.AppendEmpty()
		if v, ok := m["trace_id"].(string); ok {
			if b, err := hex.DecodeString(v); err == nil && len(b) == 16 {
				var tid pcommon.TraceID
				copy(tid[:], b)
				l.SetTraceID(tid)
			}
		}
		if v, ok := m["span_id"].(string); ok {
			if b, err := hex.DecodeString(v); err == nil && len(b) == 8 {
				var sid pcommon.SpanID
				copy(sid[:], b)
				l.SetSpanID(sid)
			}
		}
		if v, ok := m["trace_state"].(string); ok {
			l.TraceState().FromRaw(v)
		}
		if v, ok := m["attributes"].(map[string]any); ok {
			typedInterfaceToMap(v, l.Attributes())
		}
		if v, ok := m["dropped_attributes_count"]; ok {
			l.SetDroppedAttributesCount(uint32(toInt64(v)))
		}
		if v, ok := m["flags"]; ok {
			l.SetFlags(uint32(toInt64(v)))
		}
	}
	return nil
}

func jsonToMap(raw []byte) map[string]any {
	if len(raw) == 0 {
		return map[string]any{}
	}
	var m map[string]any
	if err := decodeJSON(raw, &m); err != nil {
		return map[string]any{}
	}
	return m
}

func decodeJSON(raw []byte, dest any) error {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	return decoder.Decode(dest)
}

// toInt64 accepts both new UseNumber values and float64 values written by
// earlier releases.
func toInt64(v any) int64 {
	switch n := v.(type) {
	case json.Number:
		value, _ := strconv.ParseInt(n.String(), 10, 64)
		return value
	case float64:
		return int64(n)
	case int64:
		return n
	case int:
		return int64(n)
	}
	return 0
}

func placeholders(n int) string {
	out := make([]byte, 0, n*2)
	for i := 0; i < n; i++ {
		if i > 0 {
			out = append(out, ',')
		}
		out = append(out, '?')
	}
	return string(out)
}

// ---------- T06 tag support ----------

// buildTagAllow returns a lookup set of allowlisted tag keys from config. Only
// keys in this set are indexed in jaeger_tags; other attributes remain on the
// authoritative jaeger_spans.span_attrs JSON and are not searchable by tag.
func buildTagAllow(keys []string) map[string]bool {
	if len(keys) == 0 {
		return nil
	}
	m := make(map[string]bool, len(keys))
	for _, k := range keys {
		if k = strings.TrimSpace(k); k != "" {
			m[k] = true
		}
	}
	return m
}

// mapTracesToTagRows produces jaeger_tags rows for allowlisted attributes only.
// Both resource and span attributes are indexed (a tag is a "span-level" match
// if it appears on the span or on its parent resource — Jaeger's semantic).
// Typed value columns preserve the OTLP ValueType so equality on numeric/bool
// tags does not degrade to string comparison.
func mapTracesToTagRows(td ptrace.Traces, tenant string, allow map[string]bool) []map[string]any {
	if len(allow) == 0 {
		return nil
	}
	var out []map[string]any
	for i := 0; i < td.ResourceSpans().Len(); i++ {
		rs := td.ResourceSpans().At(i)
		resAttrs := rs.Resource().Attributes()
		for j := 0; j < rs.ScopeSpans().Len(); j++ {
			ss := rs.ScopeSpans().At(j)
			for k := 0; k < ss.Spans().Len(); k++ {
				sp := ss.Spans().At(k)
				hi, lo := traceIDToHiLo(sp.TraceID())
				day := sp.StartTimestamp().AsTime().UTC().Format("2006-01-02")
				common := map[string]any{
					"span_day":    day,
					"tenant_id":   tenant,
					"trace_id_hi": hi,
					"trace_id_lo": lo,
					"span_id":     spanIDToInt64(sp.SpanID()),
				}
				appendTagRow := func(k string, v pcommon.Value) {
					if !allow[k] {
						return
					}
					row := map[string]any{"tag_key": k}
					for kk, vv := range common {
						row[kk] = vv
					}
					fillTypedValue(row, v)
					out = append(out, row)
				}
				resAttrs.Range(func(k string, v pcommon.Value) bool {
					appendTagRow(k, v)
					return true
				})
				sp.Attributes().Range(func(k string, v pcommon.Value) bool {
					appendTagRow(k, v)
					return true
				})
			}
		}
	}
	return out
}

// fillTypedValue writes the OTLP-typed value into a jaeger_tags row. Non-scalar
// types (map/slice/bytes) fall back to their AsString() form in value_string
// with value_type "str" so they remain searchable via string equality without
// producing garbled numeric comparisons.
func fillTypedValue(row map[string]any, v pcommon.Value) {
	// Defaults so NOT NULL columns are always populated.
	row["value_type"] = "str"
	row["value_string"] = ""
	row["value_int"] = int64(0)
	row["value_double"] = float64(0)
	row["value_bool"] = false
	switch v.Type() {
	case pcommon.ValueTypeStr:
		row["value_type"] = "str"
		row["value_string"] = v.Str()
	case pcommon.ValueTypeInt:
		row["value_type"] = "int"
		row["value_int"] = v.Int()
	case pcommon.ValueTypeDouble:
		row["value_type"] = "double"
		row["value_double"] = v.Double()
	case pcommon.ValueTypeBool:
		row["value_type"] = "bool"
		row["value_bool"] = v.Bool()
	default:
		row["value_type"] = "str"
		row["value_string"] = v.AsString()
	}
}

// tagAndJoin builds an INNER JOIN over jaeger_tags for each attribute in the
// query, forcing multiple tags to match on the SAME span (join on span_id).
// The returned SQL fragment is appended after `FROM jaeger_spans s`. Values are
// bound with typed columns so numeric/bool comparisons stay type-correct.
func tagAndJoin(tenant string, attrs pcommon.Map) ([]any, string) {
	if attrs.Len() == 0 {
		return nil, ""
	}
	var joins strings.Builder
	var args []any
	idx := 0
	attrs.Range(func(key string, v pcommon.Value) bool {
		alias := fmt.Sprintf("t%d", idx)
		joins.WriteString(fmt.Sprintf(
			" INNER JOIN jaeger_tags %s ON %s.tenant_id = s.tenant_id AND %s.trace_id_hi = s.trace_id_hi AND %s.trace_id_lo = s.trace_id_lo AND %s.span_id = s.span_id AND %s.span_day = s.span_day AND %s.tag_key = ?",
			alias, alias, alias, alias, alias, alias, alias))
		args = append(args, key)
		switch v.Type() {
		case pcommon.ValueTypeStr:
			joins.WriteString(fmt.Sprintf(" AND %s.value_type = 'str' AND %s.value_string = ?", alias, alias))
			args = append(args, v.Str())
		case pcommon.ValueTypeInt:
			joins.WriteString(fmt.Sprintf(" AND %s.value_type = 'int' AND %s.value_int = ?", alias, alias))
			args = append(args, v.Int())
		case pcommon.ValueTypeDouble:
			joins.WriteString(fmt.Sprintf(" AND %s.value_type = 'double' AND %s.value_double = ?", alias, alias))
			args = append(args, v.Double())
		case pcommon.ValueTypeBool:
			joins.WriteString(fmt.Sprintf(" AND %s.value_type = 'bool' AND %s.value_bool = ?", alias, alias))
			args = append(args, v.Bool())
		default:
			joins.WriteString(fmt.Sprintf(" AND %s.value_type = 'str' AND %s.value_string = ?", alias, alias))
			args = append(args, v.AsString())
		}
		idx++
		return true
	})
	return args, joins.String()
}

// RebuildTags reconstructs jaeger_tags rows for a tenant and time range from
// the authoritative jaeger_spans.span_attrs / resource_attrs JSON. Only keys in
// `allow` are indexed. Repeated calls are idempotent (PK upsert).
func RebuildTags(ctx context.Context, db *sql.DB, tenant string, startUnixNano, endUnixNano int64, allow map[string]bool) error {
	if db == nil {
		return tracestore.ErrUnavailable
	}
	if len(allow) == 0 {
		return nil
	}
	// Read every (span_day, trace_id, span_id) touched in range along with its
	// merged attribute JSON, then re-write typed EAV rows via a normal INSERT.
	rows, err := db.QueryContext(ctx, `
SELECT span_day, trace_id_hi, trace_id_lo, span_id, resource_attrs, span_attrs
FROM jaeger_spans
WHERE tenant_id = ? AND start_time_unix_nano >= ? AND start_time_unix_nano <= ?`,
		tenant, startUnixNano, endUnixNano)
	if err != nil {
		return fmt.Errorf("rebuild tags scan: %w", err)
	}
	defer rows.Close()

	var out []map[string]any
	for rows.Next() {
		var day time.Time
		var hi, lo, sid int64
		var resJSON, spanJSON string
		if err := rows.Scan(&day, &hi, &lo, &sid, &resJSON, &spanJSON); err != nil {
			return err
		}
		for _, src := range []string{resJSON, spanJSON} {
			m := jsonToMap([]byte(src))
			for k, raw := range m {
				if !allow[k] {
					continue
				}
				val := pcommon.NewValueEmpty()
				typedToValue(raw, val)
				row := map[string]any{
					"span_day":    day.UTC().Format("2006-01-02"),
					"tenant_id":   tenant,
					"trace_id_hi": hi,
					"trace_id_lo": lo,
					"span_id":     sid,
					"tag_key":     k,
				}
				fillTypedValue(row, val)
				out = append(out, row)
			}
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(out) == 0 {
		return nil
	}
	// Bulk INSERT via a temp-batched simple SQL path (small volumes only; large
	// rebuilds should use Stream Load in T08). Insert one row at a time to avoid
	// dialect quirks around multi-VALUES upsert.
	stmt := "INSERT INTO jaeger_tags (span_day,tenant_id,trace_id_hi,trace_id_lo,span_id,tag_key,value_type,value_string,value_int,value_double,value_bool) VALUES (?,?,?,?,?,?,?,?,?,?,?)"
	for _, r := range out {
		if _, err := db.ExecContext(ctx, stmt,
			r["span_day"], r["tenant_id"], r["trace_id_hi"], r["trace_id_lo"], r["span_id"], r["tag_key"],
			r["value_type"], r["value_string"], r["value_int"], r["value_double"], r["value_bool"]); err != nil {
			return fmt.Errorf("rebuild tags insert: %w", err)
		}
	}
	return nil
}

// ---------- T11 TTL / lifecycle ----------

// TTLResult reports per-table partition drop counts for observability.
type TTLResult struct {
	SpansDropped        int
	TraceIndexDropped   int
	TagsDropped         int
	CatalogDropped      int
	DependenciesDropped int
	Errors              []string
}

// DropExpiredPartitions drops day-level partitions whose name encodes a date
// strictly before `beforeDate` (YYYY-MM-DD) from the given table. Returns the
// number of partitions dropped. Works in both shared-nothing and shared-data
// (uses standard ALTER TABLE DROP PARTITION, no topology-specific operations).
func DropExpiredPartitions(ctx context.Context, db *sql.DB, table, beforeDate string) (int, error) {
	if db == nil {
		return 0, tracestore.ErrUnavailable
	}
	allowedTables := map[string]struct{}{
		"jaeger_spans":               {},
		"jaeger_trace_index":         {},
		"jaeger_tags":                {},
		"jaeger_service_ops":         {},
		"jaeger_dependencies_hourly": {},
	}
	if _, ok := allowedTables[table]; !ok {
		return 0, fmt.Errorf("unsupported TTL table %q", table)
	}
	rows, err := db.QueryContext(ctx, "SHOW PARTITIONS FROM "+table)
	if err != nil {
		return 0, fmt.Errorf("show partitions %s: %w", table, err)
	}
	type partInfo struct{ name string }
	var parts []partInfo
	for rows.Next() {
		cols, _ := rows.Columns()
		vals := make([]sql.NullString, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			rows.Close()
			return 0, err
		}
		name := vals[1].String // PartitionName (second column; first is PartitionId)
		parts = append(parts, partInfo{name: name})
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return 0, err
	}
	rows.Close()

	dropped := 0
	for _, p := range parts {
		// Expression partition names: pYYYYMMDD
		if len(p.name) != 9 || p.name[0] != 'p' {
			continue
		}
		dateStr := p.name[1:] // YYYYMMDD
		parsed := dateStr[:4] + "-" + dateStr[4:6] + "-" + dateStr[6:8]
		if parsed < beforeDate {
			if _, err := db.ExecContext(ctx, "ALTER TABLE "+table+" DROP PARTITION "+p.name); err != nil {
				return dropped, fmt.Errorf("drop partition %s.%s: %w", table, p.name, err)
			}
			dropped++
		}
	}
	return dropped, nil
}

// RunTTL drops expired partitions from all five tables. Spans, trace_index, and
// tags use RetentionDays; service_ops and dependencies use DerivedRetentionDays.
// Partial failures are collected in TTLResult.Errors (does not short-circuit).
func RunTTL(ctx context.Context, db *sql.DB, cfg Config) TTLResult {
	cfg.applyDefaults()
	result := TTLResult{}
	cutoff := time.Now().UTC().AddDate(0, 0, -cfg.RetentionDays).Format("2006-01-02")
	derivedCutoff := time.Now().UTC().AddDate(0, 0, -cfg.DerivedRetentionDays).Format("2006-01-02")

	tables := []struct {
		name   string
		before string
		field  *int
	}{
		{"jaeger_spans", cutoff, &result.SpansDropped},
		{"jaeger_trace_index", cutoff, &result.TraceIndexDropped},
		{"jaeger_tags", cutoff, &result.TagsDropped},
		{"jaeger_service_ops", derivedCutoff, &result.CatalogDropped},
		{"jaeger_dependencies_hourly", derivedCutoff, &result.DependenciesDropped},
	}
	for _, t := range tables {
		n, err := DropExpiredPartitions(ctx, db, t.name, t.before)
		*t.field = n
		if err != nil {
			result.Errors = append(result.Errors, fmt.Sprintf("%s: %v", t.name, err))
		}
	}
	return result
}

var (
	_ tracestore.Reader = (*Store)(nil)
	_ tracestore.Writer = (*Store)(nil)
	_ depstore.Reader   = (*Store)(nil)
)

// ---------- T07 service/operation catalog ----------

// mapTracesToCatalogRows emits one row per (hour_bucket, tenant, service,
// operation, span_kind) touched by the batch. The PK on jaeger_service_ops
// dedupes repeat writes, so re-sending the same span is a no-op.
func mapTracesToCatalogRows(td ptrace.Traces, tenant string) []map[string]any {
	seen := map[string]struct{}{}
	var out []map[string]any
	for i := 0; i < td.ResourceSpans().Len(); i++ {
		rs := td.ResourceSpans().At(i)
		svc := serviceName(rs.Resource().Attributes())
		if svc == "" {
			continue
		}
		for j := 0; j < rs.ScopeSpans().Len(); j++ {
			spans := rs.ScopeSpans().At(j).Spans()
			for k := 0; k < spans.Len(); k++ {
				sp := spans.At(k)
				hour := sp.StartTimestamp().AsTime().UTC().Truncate(time.Hour).Format("2006-01-02 15:04:05")
				kind := int(sp.Kind())
				key := hour + "\x00" + tenant + "\x00" + svc + "\x00" + sp.Name() + "\x00" + fmt.Sprintf("%d", kind)
				if _, dup := seen[key]; dup {
					continue
				}
				seen[key] = struct{}{}
				out = append(out, map[string]any{
					"hour_bucket":    hour,
					"tenant_id":      tenant,
					"service_name":   svc,
					"operation_name": sp.Name(),
					"span_kind":      kind,
				})
			}
		}
	}
	return out
}

// RebuildCatalog reconstructs jaeger_service_ops rows for a tenant and time
// range from the authoritative jaeger_spans. Idempotent (PK upsert).
func RebuildCatalog(ctx context.Context, db *sql.DB, tenant string, startUnixNano, endUnixNano int64) error {
	if db == nil {
		return tracestore.ErrUnavailable
	}
	_, err := db.ExecContext(ctx, `
INSERT INTO jaeger_service_ops (hour_bucket, tenant_id, service_name, operation_name, span_kind)
SELECT date_trunc('hour', from_unixtime(start_time_unix_nano / 1000000000)) AS hour_bucket,
       tenant_id, service_name, operation_name, span_kind
FROM jaeger_spans
WHERE tenant_id = ? AND start_time_unix_nano >= ? AND start_time_unix_nano <= ?
GROUP BY hour_bucket, tenant_id, service_name, operation_name, span_kind`,
		tenant, startUnixNano, endUnixNano)
	if err != nil {
		return fmt.Errorf("rebuild catalog: %w", err)
	}
	return nil
}

// spanKindIntToString maps pdata.SpanKind ints to their OTLP SpanKind names
// (matching the storagev2.Operation.span_kind field convention).
func spanKindIntToString(kind int) string {
	switch kind {
	case int(ptrace.SpanKindInternal):
		return "internal"
	case int(ptrace.SpanKindServer):
		return "server"
	case int(ptrace.SpanKindClient):
		return "client"
	case int(ptrace.SpanKindProducer):
		return "producer"
	case int(ptrace.SpanKindConsumer):
		return "consumer"
	}
	return ""
}

func spanKindStringToInt(s string) int {
	switch strings.ToLower(s) {
	case "internal":
		return int(ptrace.SpanKindInternal)
	case "server":
		return int(ptrace.SpanKindServer)
	case "client":
		return int(ptrace.SpanKindClient)
	case "producer":
		return int(ptrace.SpanKindProducer)
	case "consumer":
		return int(ptrace.SpanKindConsumer)
	}
	return int(ptrace.SpanKindUnspecified)
}

// ---------- T10 dependency aggregation ----------

// AggregateDependencies reconstructs jaeger_dependencies_hourly for a tenant
// and time range by self-joining jaeger_spans on parent_span_id -> span_id
// to derive cross-service edges. Only spans whose parent is in a DIFFERENT
// service produce a dependency edge (Jaeger semantic). Idempotent: PK upsert.
func AggregateDependencies(ctx context.Context, db *sql.DB, tenant string, startUnixNano, endUnixNano int64) error {
	if db == nil {
		return tracestore.ErrUnavailable
	}
	_, err := db.ExecContext(ctx, `
INSERT INTO jaeger_dependencies_hourly (hour_bucket, tenant_id, parent_service, child_service, call_count)
SELECT
  date_trunc('hour', from_unixtime(c.start_time_unix_nano / 1000000000)) AS hour_bucket,
  c.tenant_id,
  p.service_name AS parent_service,
  c.service_name AS child_service,
  COUNT(*) AS call_count
FROM jaeger_spans c
INNER JOIN jaeger_spans p
  ON c.tenant_id = p.tenant_id
  AND c.trace_id_hi = p.trace_id_hi
  AND c.trace_id_lo = p.trace_id_lo
  AND c.parent_span_id = p.span_id
WHERE c.tenant_id = ?
  AND c.start_time_unix_nano >= ?
  AND c.start_time_unix_nano <= ?
  AND c.parent_span_id != 0
  AND p.service_name != c.service_name
GROUP BY hour_bucket, c.tenant_id, p.service_name, c.service_name`,
		tenant, startUnixNano, endUnixNano)
	if err != nil {
		return fmt.Errorf("aggregate dependencies: %w", err)
	}
	return nil
}
