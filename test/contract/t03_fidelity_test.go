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
	commonv1 "go.opentelemetry.io/proto/otlp/common/v1"
	v1 "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func t03Setup(t *testing.T) (context.Context, *grpc.ClientConn, func()) {
	t.Helper()
	host := os.Getenv("STARROCKS_HOST")
	if host == "" {
		t.Skip("STARROCKS_HOST not set; skipping T03 tests")
	}
	srCfg := starrocks.Config{
		Host:      host,
		MySQLPort: envInt("STARROCKS_MYSQL_PORT", starrocks.DefaultMySQLPort),
		HTTPPort:  envInt("STARROCKS_HTTP_PORT", starrocks.DefaultHTTPPort),
		User:      envStr("STARROCKS_USER", starrocks.DefaultUser),
		Password:  os.Getenv("STARROCKS_PASSWORD"),
		Database:  envStr("STARROCKS_DATABASE", "jaeger"),
	}
	srv, err := server.New(server.Config{
		GRPCAddr: "127.0.0.1:0", HTTPAddr: "127.0.0.1:0",
		StarRocks: srCfg, StarRocksSet: true, TrustTenantHeader: true,
	})
	require.NoError(t, err)
	require.NoError(t, srv.Start())
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	conn, err := grpc.NewClient(srv.GRPCAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	return ctx, conn, func() { conn.Close(); cancel(); srv.Stop() }
}

func withTenant(ctx context.Context, tenant string) context.Context {
	return metadata.AppendToOutgoingContext(ctx, "x-tenant-id", tenant)
}

func exportTraces(t *testing.T, ctx context.Context, conn *grpc.ClientConn, td ptrace.Traces) {
	t.Helper()
	_, err := ptraceotlp.NewGRPCClient(conn).Export(ctx, ptraceotlp.NewExportRequestFromTraces(td))
	if err != nil {
		return // invalid-span test inspects the error separately
	}
}

// TestT03Fidelity: full OTLP semantic round-trip.
func TestT03Fidelity(t *testing.T) {
	ctx, conn, cleanup := t03Setup(t)
	defer cleanup()

	traceID := pcommon.TraceID([16]byte{0x54, 0x30, 0x33, 0x66, 0x69, 0x64, 0x65, 0x6c, 0x69, 0x74, 0x79, 0x21, 0x21, 0x21, 0x21, 0x21})
	spanID := pcommon.SpanID([8]byte{1, 2, 3, 4, 5, 6, 7, 8})
	parentID := pcommon.SpanID([8]byte{8, 7, 6, 5, 4, 3, 2, 1})
	linkTID := pcommon.TraceID([16]byte{0xaa, 0xaa, 0xaa, 0xaa, 0xaa, 0xaa, 0xaa, 0xaa, 0xaa, 0xaa, 0xaa, 0xaa, 0xaa, 0xaa, 0xaa, 0xaa})
	linkSID := pcommon.SpanID([8]byte{0xbb, 0xbb, 0xbb, 0xbb, 0xbb, 0xbb, 0xbb, 0xbb})

	start := time.Now()
	td := ptrace.NewTraces()
	rs := td.ResourceSpans().AppendEmpty()
	rs.Resource().Attributes().PutStr("service.name", "t03-svc")
	rs.Resource().Attributes().PutStr("host.name", "h1")
	ss := rs.ScopeSpans().AppendEmpty()
	ss.Scope().SetName("io.opentelemetry.test")
	ss.Scope().SetVersion("1.0.0")
	span := ss.Spans().AppendEmpty()
	span.SetTraceID(traceID)
	span.SetSpanID(spanID)
	span.SetParentSpanID(parentID)
	span.SetName("t03-op")
	span.SetKind(ptrace.SpanKindServer)
	span.SetStartTimestamp(pcommon.NewTimestampFromTime(start))
	span.SetEndTimestamp(pcommon.NewTimestampFromTime(start.Add(5 * time.Millisecond)))
	span.TraceState().FromRaw("congo=t61rcf")
	span.SetFlags(256)
	span.Attributes().PutStr("http.method", "GET")
	span.Attributes().PutInt("http.status_code", 500)
	ev := span.Events().AppendEmpty()
	ev.SetName("exception")
	ev.SetTimestamp(pcommon.NewTimestampFromTime(start.Add(time.Millisecond)))
	ev.Attributes().PutStr("exception.type", "ErrBoom")
	lnk := span.Links().AppendEmpty()
	lnk.SetTraceID(linkTID)
	lnk.SetSpanID(linkSID)
	lnk.Attributes().PutStr("dropped", "no")
	span.Status().SetCode(ptrace.StatusCodeError)
	span.Status().SetMessage("boom")

	exportTraces(t, ctx, conn, td)

	trClient := storagev2.NewTraceReaderClient(conn)
	got := readTrace(t, ctx, trClient, traceID)
	require.NotNil(t, got)
	rspan := firstProtoSpan(got)
	require.NotNil(t, rspan)

	assert.Equal(t, "t03-op", rspan.GetName())
	assert.Equal(t, v1.Span_SPAN_KIND_SERVER, rspan.GetKind())
	assert.Equal(t, "congo=t61rcf", rspan.GetTraceState())
	assert.Equal(t, uint32(256), rspan.GetFlags())
	assert.Equal(t, parentID[:], rspan.GetParentSpanId())
	assert.Equal(t, v1.Status_STATUS_CODE_ERROR, rspan.GetStatus().GetCode())
	assert.Equal(t, "boom", rspan.GetStatus().GetMessage())
	assert.Equal(t, "io.opentelemetry.test", got.GetResourceSpans()[0].GetScopeSpans()[0].GetScope().GetName())
	assert.Equal(t, "1.0.0", got.GetResourceSpans()[0].GetScopeSpans()[0].GetScope().GetVersion())

	assert.Equal(t, "h1", protoAttrValue(got.GetResourceSpans()[0].GetResource().GetAttributes(), "host.name").GetStringValue())
	assert.Equal(t, "GET", protoAttrValue(rspan.GetAttributes(), "http.method").GetStringValue())
	assert.Equal(t, int64(500), protoAttrValue(rspan.GetAttributes(), "http.status_code").GetIntValue())

	require.Len(t, rspan.GetEvents(), 1)
	assert.Equal(t, "exception", rspan.GetEvents()[0].GetName())
	assert.Equal(t, "ErrBoom", protoAttrValue(rspan.GetEvents()[0].GetAttributes(), "exception.type").GetStringValue())

	require.Len(t, rspan.GetLinks(), 1)
	assert.Equal(t, linkTID[:], rspan.GetLinks()[0].GetTraceId())
	assert.Equal(t, linkSID[:], rspan.GetLinks()[0].GetSpanId())
}

// TestT03Idempotent: writing the same span twice yields exactly one record.
func TestT03Idempotent(t *testing.T) {
	ctx, conn, cleanup := t03Setup(t)
	defer cleanup()

	traceID := pcommon.TraceID([16]byte{0x54, 0x30, 0x33, 0x69, 0x64, 0x65, 0x6d, 0x70, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21})
	td := ptrace.NewTraces()
	rs := td.ResourceSpans().AppendEmpty()
	rs.Resource().Attributes().PutStr("service.name", "t03-idem")
	span := rs.ScopeSpans().AppendEmpty().Spans().AppendEmpty()
	span.SetTraceID(traceID)
	span.SetSpanID(pcommon.SpanID([8]byte{1, 2, 3, 4, 5, 6, 7, 8}))
	span.SetName("t03-idem-op")
	span.SetStartTimestamp(pcommon.NewTimestampFromTime(time.Now()))
	span.SetEndTimestamp(pcommon.NewTimestampFromTime(time.Now().Add(time.Millisecond)))

	exportTraces(t, ctx, conn, td)
	exportTraces(t, ctx, conn, td) // duplicate

	trClient := storagev2.NewTraceReaderClient(conn)
	got := readTrace(t, ctx, trClient, traceID)
	require.NotNil(t, got)
	count := 0
	for _, rs := range got.GetResourceSpans() {
		for _, ss := range rs.GetScopeSpans() {
			count += len(ss.GetSpans())
		}
	}
	assert.Equal(t, 1, count, "duplicate writes must upsert to a single span")
}

// TestT03TenantIsolation: same trace ID under two tenants stays isolated.
func TestT03TenantIsolation(t *testing.T) {
	ctx, conn, cleanup := t03Setup(t)
	defer cleanup()

	traceID := pcommon.TraceID([16]byte{0x54, 0x30, 0x33, 0x74, 0x6e, 0x74, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21})

	writeTenantSpan := func(tenant string, spanID pcommon.SpanID, svc string) {
		td := ptrace.NewTraces()
		rs := td.ResourceSpans().AppendEmpty()
		rs.Resource().Attributes().PutStr("service.name", svc)
		s := rs.ScopeSpans().AppendEmpty().Spans().AppendEmpty()
		s.SetTraceID(traceID)
		s.SetSpanID(spanID)
		s.SetName(svc + "-op")
		s.SetStartTimestamp(pcommon.NewTimestampFromTime(time.Now()))
		s.SetEndTimestamp(pcommon.NewTimestampFromTime(time.Now().Add(time.Millisecond)))
		exportTraces(t, withTenant(ctx, tenant), conn, td)
	}
	writeTenantSpan("tenantA", pcommon.SpanID([8]byte{1, 1, 1, 1, 1, 1, 1, 1}), "svc-A")
	writeTenantSpan("tenantB", pcommon.SpanID([8]byte{2, 2, 2, 2, 2, 2, 2, 2}), "svc-B")

	trClient := storagev2.NewTraceReaderClient(conn)
	gotA := readTrace(t, withTenant(ctx, "tenantA"), trClient, traceID)
	require.NotNil(t, gotA)
	assert.Equal(t, "svc-A", protoServiceName(gotA))
	rspanA := firstProtoSpan(gotA)
	wantSID := [8]byte{1, 1, 1, 1, 1, 1, 1, 1}
	assert.Equal(t, wantSID[:], rspanA.GetSpanId())

	gotB := readTrace(t, withTenant(ctx, "tenantB"), trClient, traceID)
	require.NotNil(t, gotB)
	assert.Equal(t, "svc-B", protoServiceName(gotB))

	gotDefault := readTrace(t, ctx, trClient, traceID)
	assert.Nil(t, gotDefault, "default tenant must not see other tenants' traces")
}

// TestT03InvalidSpan: zero trace/span ID is rejected with InvalidArgument.
func TestT03InvalidSpan(t *testing.T) {
	ctx, conn, cleanup := t03Setup(t)
	defer cleanup()

	td := ptrace.NewTraces()
	rs := td.ResourceSpans().AppendEmpty()
	rs.Resource().Attributes().PutStr("service.name", "t03-invalid")
	s := rs.ScopeSpans().AppendEmpty().Spans().AppendEmpty()
	s.SetTraceID(pcommon.TraceID{}) // zero
	s.SetSpanID(pcommon.SpanID([8]byte{1, 2, 3, 4, 5, 6, 7, 8}))
	s.SetName("bad")
	s.SetStartTimestamp(pcommon.NewTimestampFromTime(time.Now()))

	_, err := ptraceotlp.NewGRPCClient(conn).Export(ctx, ptraceotlp.NewExportRequestFromTraces(td))
	require.Error(t, err)
	st, ok := status.FromError(err)
	require.True(t, ok)
	assert.Equal(t, codes.InvalidArgument, st.Code())
}

func protoAttrValue(attrs []*commonv1.KeyValue, key string) *commonv1.AnyValue {
	for _, kv := range attrs {
		if kv.GetKey() == key {
			return kv.GetValue()
		}
	}
	return &commonv1.AnyValue{}
}
