package starrocks

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"iter"
	"net/http"
	"time"

	"github.com/shenzichao/jaeger-starrocks-adapter/internal/proto/storagev2"
	"github.com/shenzichao/jaeger-starrocks-adapter/internal/storage/api/depstore"
	"github.com/shenzichao/jaeger-starrocks-adapter/internal/storage/api/tracestore"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
)

// Store is the StarRocks-backed implementation of the tracestore and depstore
// seams. In stub mode (db == nil) writes are no-ops and reads return empty;
// this is used when StarRocks is not configured or not reachable so the process
// still serves while downstream readiness reports not-ready.
type Store struct {
	config     Config
	database   string
	db         *sql.DB
	httpClient *http.Client
}

// NewStubStore returns a non-persisting store.
func NewStubStore() *Store {
	return &Store{}
}

// NewStore opens a connection to StarRocks, runs migrations, and returns a
// persisting store. It returns an error if StarRocks is unreachable.
func NewStore(ctx context.Context, cfg Config) (*Store, error) {
	dbName := cfg.Database
	if dbName == "" {
		dbName = defaultDatabase
	}
	db, err := NewDB(ctx, cfg)
	if err != nil {
		return nil, err
	}
	if err := Migrate(ctx, db); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("migrate: %w", err)
	}
	return &Store{
		config:   cfg,
		database: dbName,
		db:       db,
		httpClient: &http.Client{
			Timeout: 30 * time.Second,
			CheckRedirect: func(req *http.Request, via []*http.Request) error {
				// Re-attach auth + stream-load headers on cross-host 307 to BE.
				req.SetBasicAuth(cfg.User, cfg.Password)
				req.Header.Set("format", "json")
				req.Header.Set("strip_outer_array", "true")
				req.Header.Set("Expect", "100-continue")
				return nil
			},
		},
	}, nil
}

func (s *Store) Close() {
	if s.db != nil {
		_ = s.db.Close()
	}
}

// ---------- Write ----------

func (s *Store) WriteTraces(ctx context.Context, td ptrace.Traces) error {
	if s.db == nil {
		return nil
	}
	spanRows, indexRows := mapTracesToRows(td)
	if len(spanRows) == 0 {
		return nil
	}
	if err := s.streamLoad(ctx, "jaeger_spans", spanRows); err != nil {
		return fmt.Errorf("write spans: %w", err)
	}
	if len(indexRows) > 0 {
		if err := s.streamLoad(ctx, "jaeger_trace_index", indexRows); err != nil {
			return fmt.Errorf("write trace index: %w", err)
		}
	}
	return nil
}

func (s *Store) streamLoad(ctx context.Context, table string, rows []map[string]any) error {
	body, err := json.Marshal(rows)
	if err != nil {
		return fmt.Errorf("marshal rows: %w", err)
	}
	url := fmt.Sprintf("http://%s:%d/api/%s/%s/_stream_load",
		s.config.Host, s.config.HTTPPort, s.database, table)
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("format", "json")
	req.Header.Set("strip_outer_array", "true")
	req.Header.Set("Expect", "100-continue")
	req.SetBasicAuth(s.config.User, s.config.Password)

	resp, err := s.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("stream load %s: %w", table, err)
	}
	defer resp.Body.Close()
	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode >= 300 {
		return fmt.Errorf("stream load %s: status %d: %s", table, resp.StatusCode, string(respBody))
	}
	var slr streamLoadResponse
	if err := json.Unmarshal(respBody, &slr); err == nil {
		if slr.Status != "Success" && slr.Status != "Publish Timeout" {
			return fmt.Errorf("stream load %s: status=%s msg=%s", table, slr.Status, slr.Message)
		}
	}
	return nil
}

type streamLoadResponse struct {
	Status  string `json:"Status"`
	Message string `json:"Message"`
}

// ---------- Read ----------

func (s *Store) GetTraces(ctx context.Context, params ...tracestore.GetTraceParams) iter.Seq2[[]ptrace.Traces, error] {
	return func(yield func([]ptrace.Traces, error) bool) {
		if s.db == nil {
			return
		}
		for _, p := range params {
			td, err := s.readTrace(ctx, p.TraceID)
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

func (s *Store) readTrace(ctx context.Context, traceID pcommon.TraceID) (ptrace.Traces, error) {
	hi, lo := traceIDToHiLo(traceID)

	dayRows, err := s.db.QueryContext(ctx,
		"SELECT span_day FROM jaeger_trace_index WHERE tenant_id = ? AND trace_id_hi = ? AND trace_id_lo = ?",
		DefaultTenant, hi, lo)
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

	args := []any{DefaultTenant, hi, lo}
	for _, d := range days {
		args = append(args, d)
	}
	query := fmt.Sprintf(
		"SELECT span_id, parent_span_id, start_time_unix_nano, duration_nano, service_name, operation_name, span_kind, status_code, status_message, flags FROM jaeger_spans WHERE tenant_id = ? AND trace_id_hi = ? AND trace_id_lo = ? AND span_day IN (%s) ORDER BY start_time_unix_nano",
		placeholders(len(days)))

	spanRows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return ptrace.NewTraces(), fmt.Errorf("query spans: %w", err)
	}
	defer spanRows.Close()

	td := ptrace.NewTraces()
	services := make(map[string]ptrace.ResourceSpans)
	for spanRows.Next() {
		var spanID, parentID, startNano, durNano int64
		var svc, op, statusMsg string
		var kind, statusCode, flags int
		if err := spanRows.Scan(&spanID, &parentID, &startNano, &durNano, &svc, &op, &kind, &statusCode, &statusMsg, &flags); err != nil {
			return ptrace.NewTraces(), err
		}
		rs, ok := services[svc]
		if !ok {
			rs = td.ResourceSpans().AppendEmpty()
			rs.Resource().Attributes().PutStr("service.name", svc)
			services[svc] = rs
		}
		span := rs.ScopeSpans().AppendEmpty().Spans().AppendEmpty()
		span.SetTraceID(traceID)
		span.SetSpanID(int64ToSpanID(spanID))
		if parentID != 0 {
			span.SetParentSpanID(int64ToSpanID(parentID))
		}
		span.SetStartTimestamp(pcommon.NewTimestampFromTime(time.Unix(0, startNano)))
		span.SetEndTimestamp(pcommon.NewTimestampFromTime(time.Unix(0, startNano+durNano)))
		span.SetName(op)
		span.SetKind(ptrace.SpanKind(kind))
		span.Status().SetCode(ptrace.StatusCode(statusCode))
		span.Status().SetMessage(statusMsg)
		span.SetFlags(uint32(flags))
	}
	if err := spanRows.Err(); err != nil {
		return ptrace.NewTraces(), err
	}
	return td, nil
}

// ---------- Not yet implemented (later tickets) ----------

func (s *Store) GetServices(context.Context) ([]string, error) { return nil, nil }

func (s *Store) GetOperations(context.Context, tracestore.OperationQueryParams) ([]tracestore.Operation, error) {
	return nil, nil
}

func (s *Store) FindTraces(context.Context, tracestore.TraceQueryParams) iter.Seq2[[]ptrace.Traces, error] {
	return emptySeq[[]ptrace.Traces]()
}

func (s *Store) FindTraceIDs(context.Context, tracestore.TraceQueryParams) iter.Seq2[[]tracestore.FoundTraceID, error] {
	return emptySeq[[]tracestore.FoundTraceID]()
}

func (s *Store) GetDependencies(context.Context, depstore.QueryParameters) ([]*storagev2.Dependency, error) {
	return nil, nil
}

// ---------- mapping ----------

func mapTracesToRows(td ptrace.Traces) (spans []map[string]any, index []map[string]any) {
	for i := 0; i < td.ResourceSpans().Len(); i++ {
		rs := td.ResourceSpans().At(i)
		svc := serviceName(rs.Resource().Attributes())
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
					"tenant_id":            DefaultTenant,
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
					"trace_state":          span.TraceState(),
					"flags":                int(span.Flags()),
					"resource_attrs":       map[string]any{},
					"span_attrs":           map[string]any{},
					"events":               map[string]any{},
					"links":                map[string]any{},
					"scope_name":           scopeName,
					"scope_version":        scopeVersion,
				})
				index = append(index, map[string]any{
					"tenant_id":            DefaultTenant,
					"trace_id_hi":          hi,
					"trace_id_lo":          lo,
					"span_day":             day,
					"start_time_unix_nano": startNano,
					"end_time_unix_nano":   endNano,
					"service_names":        []string{svc},
				})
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

func emptySeq[T any]() iter.Seq2[T, error] {
	return func(func(T, error) bool) {}
}

var (
	_ tracestore.Reader = (*Store)(nil)
	_ tracestore.Writer = (*Store)(nil)
	_ depstore.Reader   = (*Store)(nil)
)
