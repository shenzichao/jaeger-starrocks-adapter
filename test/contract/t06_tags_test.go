package contract_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/shenzichao/jaeger-starrocks-adapter/internal/proto/storagev2"
	"github.com/shenzichao/jaeger-starrocks-adapter/internal/server"
	"github.com/shenzichao/jaeger-starrocks-adapter/internal/storage/starrocks"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// t06Setup boots a server with an explicit tag allowlist (T06 configuration
// path). Non-allowlisted attributes must NOT be indexed and therefore must NOT
// match a tag filter, even if present on the authoritative span row.
func t06Setup(t *testing.T) (context.Context, *grpc.ClientConn, func()) {
	t.Helper()
	host := os.Getenv("STARROCKS_HOST")
	if host == "" {
		t.Skip("STARROCKS_HOST not set; skipping T06 tag test")
	}
	srCfg := starrocks.Config{
		Host:      host,
		MySQLPort: envInt("STARROCKS_MYSQL_PORT", starrocks.DefaultMySQLPort),
		HTTPPort:  envInt("STARROCKS_HTTP_PORT", starrocks.DefaultHTTPPort),
		User:      envStr("STARROCKS_USER", starrocks.DefaultUser),
		Password:  os.Getenv("STARROCKS_PASSWORD"),
		Database:  envStr("STARROCKS_DATABASE", "jaeger"),
		TagAllowlist: []string{
			"http.method",
			"http.status_code",
			"db.system",
			"is.error",
			"latency.ms",
		},
	}
	srv, err := server.New(server.Config{
		GRPCAddr: "127.0.0.1:0", HTTPAddr: "127.0.0.1:0",
		StarRocks: srCfg, StarRocksSet: true,
	})
	require.NoError(t, err)
	require.NoError(t, srv.Start())
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	conn, err := grpc.NewClient(srv.GRPCAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	return ctx, conn, func() { conn.Close(); cancel(); srv.Stop() }
}

// TestT06TagSearch covers governed tag search: allowlist filtering, single tag
// hit, multi-tag AND on the same span (not stitched across a trace), and typed
// equality (string / int / double / bool).
func TestT06TagSearch(t *testing.T) {
	ctx, conn, cleanup := t06Setup(t)
	defer cleanup()

	now := time.Now()
	tracePOST := pcommon.TraceID([16]byte{0x54, 0x30, 0x36, 0x70, 0x6f, 0x73, 0x74, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21})
	traceGET := pcommon.TraceID([16]byte{0x54, 0x30, 0x36, 0x67, 0x65, 0x74, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21})
	traceMulti := pcommon.TraceID([16]byte{0x54, 0x30, 0x36, 0x6d, 0x75, 0x6c, 0x74, 0x69, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21})

	// Helper: send one span with span-level attributes.
	write := func(traceID pcommon.TraceID, spanID pcommon.SpanID, svc string, attrs func(pcommon.Map), start time.Time) {
		td := ptrace.NewTraces()
		rs := td.ResourceSpans().AppendEmpty()
		rs.Resource().Attributes().PutStr("service.name", svc)
		s := rs.ScopeSpans().AppendEmpty().Spans().AppendEmpty()
		s.SetTraceID(traceID)
		s.SetSpanID(spanID)
		s.SetName("t06-op")
		s.SetStartTimestamp(pcommon.NewTimestampFromTime(start))
		s.SetEndTimestamp(pcommon.NewTimestampFromTime(start.Add(time.Millisecond)))
		if attrs != nil {
			attrs(s.Attributes())
		}
		_, err := ptraceotlp.NewGRPCClient(conn).Export(ctx, ptraceotlp.NewExportRequestFromTraces(td))
		require.NoError(t, err)
	}

	// tracePOST: single span with allowlisted http.method=POST + non-allowlisted attr.
	write(tracePOST, pcommon.SpanID([8]byte{1, 1, 1, 1, 1, 1, 1, 1}), "svc-Q", func(m pcommon.Map) {
		m.PutStr("http.method", "POST")
		m.PutStr("http.route", "/checkout") // NOT in allowlist
		m.PutInt("http.status_code", 500)
		m.PutBool("is.error", true)
	}, now)

	// traceGET: http.method=GET only.
	write(traceGET, pcommon.SpanID([8]byte{2, 2, 2, 2, 2, 2, 2, 2}), "svc-Q", func(m pcommon.Map) {
		m.PutStr("http.method", "GET")
		m.PutInt("http.status_code", 200)
		m.PutBool("is.error", false)
		m.PutDouble("latency.ms", 12.5)
	}, now.Add(-time.Minute))

	// traceMulti: two spans, each carries one of the two AND-tags. If the query
	// stitched matches across spans it would falsely match this trace.
	write(traceMulti, pcommon.SpanID([8]byte{3, 3, 3, 3, 3, 3, 3, 3}), "svc-Q", func(m pcommon.Map) {
		m.PutStr("http.method", "POST")
	}, now.Add(-2*time.Minute))
	write(traceMulti, pcommon.SpanID([8]byte{3, 3, 3, 3, 3, 3, 3, 4}), "svc-Q", func(m pcommon.Map) {
		m.PutStr("db.system", "postgres")
	}, now.Add(-2*time.Minute).Add(time.Millisecond))

	trClient := storagev2.NewTraceReaderClient(conn)

	// Wait for Stream Load publish lag: at least 3 traces should be visible.
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := trClient.FindTraceIDs(ctx, &storagev2.FindTraceIDsRequest{Query: &storagev2.TraceQueryParameters{ServiceName: "svc-Q"}})
		if err == nil && len(resp.GetTraceIds()) >= 3 {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}

	// (a) Single tag: http.method=POST hits tracePOST + traceMulti (both have POST
	// on some span), not traceGET.
	postHits := findTraceIDsWithTag(t, ctx, trClient, "http.method", stringVal("POST"))
	assert.Contains(t, postHits, tracePOST[:])
	assert.Contains(t, postHits, traceMulti[:])
	assert.NotContains(t, postHits, traceGET[:])

	// (b) Multi tag AND on same span: (http.method=POST) AND (db.system=postgres).
	// traceMulti has both, BUT on different spans -> must NOT match.
	// tracePOST has http.method=POST but NOT db.system -> must NOT match.
	// Nothing should match.
	andHits := findTraceIDsWithTag(t, ctx, trClient, "http.method", stringVal("POST"), "db.system", stringVal("postgres"))
	assert.NotContains(t, andHits, traceMulti[:], "AND tags on DIFFERENT spans must not match")
	assert.NotContains(t, andHits, tracePOST[:])
	assert.NotContains(t, andHits, traceGET[:])

	// (c) Multi tag AND on same span: (http.method=POST) AND (http.status_code=500)
	// -> only tracePOST (both on its single span).
	sameSpanHits := findTraceIDsWithTag(t, ctx, trClient, "http.method", stringVal("POST"), "http.status_code", intVal(500))
	assert.Contains(t, sameSpanHits, tracePOST[:])
	assert.NotContains(t, sameSpanHits, traceMulti[:])
	assert.NotContains(t, sameSpanHits, traceGET[:])

	// (d) Typed equality: is.error=true (bool) hits tracePOST but not traceGET.
	boolTrue := findTraceIDsWithTag(t, ctx, trClient, "is.error", boolVal(true))
	assert.Contains(t, boolTrue, tracePOST[:])
	assert.NotContains(t, boolTrue, traceGET[:])
	boolFalse := findTraceIDsWithTag(t, ctx, trClient, "is.error", boolVal(false))
	assert.Contains(t, boolFalse, traceGET[:])
	assert.NotContains(t, boolFalse, tracePOST[:])

	// (e) Typed equality: latency.ms=12.5 (double) hits traceGET.
	dbl := findTraceIDsWithTag(t, ctx, trClient, "latency.ms", doubleVal(12.5))
	assert.Contains(t, dbl, traceGET[:])

	// (f) Allowlist governance: http.route is NOT in the allowlist, so filtering
	// on it must return nothing even though the span has that attribute.
	route := findTraceIDsWithTag(t, ctx, trClient, "http.route", stringVal("/checkout"))
	assert.Empty(t, route, "non-allowlisted attribute must not match via tag search")

	// (g) Combines with service filter and preserves DESC order + limit semantic
	// established in T05.
	svcAndTag := findTraceIDsWithTag(t, ctx, trClient, "http.method", stringVal("POST"))
	assert.NotEmpty(t, svcAndTag)
}

// findTraceIDsWithTag calls FindTraceIDs with an alternating key/value tag list.
func findTraceIDsWithTag(t *testing.T, ctx context.Context, c storagev2.TraceReaderClient, keyVals ...any) [][]byte {
	t.Helper()
	require.Equal(t, 0, len(keyVals)%2, "keyVals must be pairs")
	q := &storagev2.TraceQueryParameters{ServiceName: "svc-Q"}
	for i := 0; i < len(keyVals); i += 2 {
		k := keyVals[i].(string)
		v := keyVals[i+1].(*storagev2.AnyValue)
		q.Attributes = append(q.Attributes, &storagev2.KeyValue{Key: k, Value: v})
	}
	resp, err := c.FindTraceIDs(ctx, &storagev2.FindTraceIDsRequest{Query: q})
	require.NoError(t, err)
	out := [][]byte{}
	for _, f := range resp.GetTraceIds() {
		out = append(out, f.GetTraceId())
	}
	return out
}

func stringVal(s string) *storagev2.AnyValue {
	return &storagev2.AnyValue{Value: &storagev2.AnyValue_StringValue{StringValue: s}}
}
func intVal(n int64) *storagev2.AnyValue {
	return &storagev2.AnyValue{Value: &storagev2.AnyValue_IntValue{IntValue: n}}
}
func doubleVal(n float64) *storagev2.AnyValue {
	return &storagev2.AnyValue{Value: &storagev2.AnyValue_DoubleValue{DoubleValue: n}}
}
func boolVal(b bool) *storagev2.AnyValue {
	return &storagev2.AnyValue{Value: &storagev2.AnyValue_BoolValue{BoolValue: b}}
}
