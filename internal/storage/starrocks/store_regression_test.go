package starrocks

import (
	"context"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"testing"
	"time"

	"github.com/shenzichao/jaeger-starrocks-adapter/internal/storage/api/tracestore"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"google.golang.org/grpc/metadata"
)

func TestStreamLoadRejectsNonJSONSuccess(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("not a StarRocks response"))
	}))
	defer server.Close()
	parsed, err := url.Parse(server.URL)
	require.NoError(t, err)
	host, portText, err := splitHostPort(parsed.Host)
	require.NoError(t, err)
	port, err := strconv.Atoi(portText)
	require.NoError(t, err)

	store := &Store{
		config:     Config{Host: host, HTTPPort: port},
		database:   "jaeger",
		httpClient: server.Client(),
	}
	err = store.streamLoadOnce(context.Background(), "jaeger_spans", []byte("[]"))
	require.ErrorContains(t, err, "invalid success response")
	require.True(t, isTransientStreamLoadError(err))
}

func TestTypedJSONRoundTripPreservesInt64AndEventNanoseconds(t *testing.T) {
	attrs := pcommon.NewMap()
	attrs.PutInt("large", math.MaxInt64)
	raw, err := json.Marshal(mapToTypedInterface(attrs))
	require.NoError(t, err)
	decoded := pcommon.NewMap()
	typedInterfaceToMap(jsonToMap(raw), decoded)
	value, ok := decoded.Get("large")
	require.True(t, ok)
	require.Equal(t, int64(math.MaxInt64), value.Int())

	traces := ptrace.NewTraces()
	event := traces.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans().AppendEmpty().Events().AppendEmpty()
	const timestamp = int64(1_725_555_555_555_555_557)
	event.SetTimestamp(pcommon.Timestamp(timestamp))
	eventRaw, err := json.Marshal(eventsToRaw(traces.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0).Events()))
	require.NoError(t, err)
	roundTrip := ptrace.NewSpanEventSlice()
	require.NoError(t, jsonToEvents(eventRaw, roundTrip))
	require.Equal(t, pcommon.Timestamp(timestamp), roundTrip.At(0).Timestamp())
}

func TestMapTracesToRowsDeduplicatesTouchedTraceDays(t *testing.T) {
	td := ptrace.NewTraces()
	rs := td.ResourceSpans().AppendEmpty()
	rs.Resource().Attributes().PutStr("service.name", "checkout")
	spans := rs.ScopeSpans().AppendEmpty().Spans()
	traceID := pcommon.TraceID([16]byte{1, 2, 3})
	start := pcommon.NewTimestampFromTime(time.Date(2026, 7, 23, 1, 0, 0, 0, time.UTC))
	for i := range 2 {
		span := spans.AppendEmpty()
		span.SetTraceID(traceID)
		span.SetSpanID(pcommon.SpanID([8]byte{byte(i + 1)}))
		span.SetStartTimestamp(start + pcommon.Timestamp(i))
		span.SetEndTimestamp(start + pcommon.Timestamp(i+1))
	}
	rows, touched := mapTracesToRows(td, DefaultTenant)
	require.Len(t, rows, 2)
	require.Len(t, touched, 1)
}

func TestRedirectTargetRequiresExactAllowlistedHost(t *testing.T) {
	require.True(t, redirectTargetAllowed("BE-01.INTERNAL.",
		map[string]struct{}{"be-01.internal": {}}))
	require.False(t, redirectTargetAllowed("127.0.0.1",
		map[string]struct{}{"localhost": {}}))
}

func TestTenantContextDoesNotTrustRawMetadata(t *testing.T) {
	untrusted := metadata.NewIncomingContext(
		context.Background(),
		metadata.Pairs("x-tenant-id", "victim"),
	)
	require.Equal(t, DefaultTenant, tenantFromContext(untrusted))
	require.Equal(t, "trusted", tenantFromContext(ContextWithTenant(untrusted, "trusted")))
}

func TestFindTraceIDsUsesWholeTraceIndexAndSameDayTagJoin(t *testing.T) {
	attrs := pcommon.NewMap()
	attrs.PutStr("http.method", "POST")
	query, _ := buildFindTraceIDsQuery(DefaultTenant, tracestore.TraceQueryParams{
		ServiceName: "checkout",
		Attributes:  attrs,
	})
	require.Contains(t, query, "INNER JOIN jaeger_trace_index i")
	require.Contains(t, query, "MIN(i.start_time_unix_nano) AS trace_start")
	require.Contains(t, query, ".span_day = s.span_day")
	require.NotContains(t, query, "MIN(s.start_time_unix_nano) AS trace_start")
}

func TestMarshalStreamLoadBatchesHonorsRowAndByteLimits(t *testing.T) {
	rows := []map[string]any{
		{"span_id": 1, "name": "a"},
		{"span_id": 2, "name": "b"},
		{"span_id": 3, "name": "c"},
	}
	byRows, err := marshalStreamLoadBatches(rows, 2, 1<<20)
	require.NoError(t, err)
	require.Len(t, byRows, 2)

	oneRow, err := json.Marshal([]map[string]any{rows[0]})
	require.NoError(t, err)
	byBytes, err := marshalStreamLoadBatches(rows, 100, len(oneRow))
	require.NoError(t, err)
	require.Len(t, byBytes, 3)
	for _, body := range byBytes {
		require.LessOrEqual(t, len(body), len(oneRow))
	}
}

func splitHostPort(hostPort string) (string, string, error) {
	parsed, err := url.Parse("http://" + hostPort)
	if err != nil {
		return "", "", err
	}
	return parsed.Hostname(), parsed.Port(), nil
}
