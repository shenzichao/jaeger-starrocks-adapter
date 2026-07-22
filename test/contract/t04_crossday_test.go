package contract_test

import (
	"os"
	"testing"
	"time"

	"github.com/shenzichao/jaeger-starrocks-adapter/internal/proto/storagev2"
	"github.com/shenzichao/jaeger-starrocks-adapter/internal/storage/starrocks"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
)

// TestT04CrossDay: a trace whose spans land on two different span_day
// partitions is returned in full by a no-time-condition GetTrace.
func TestT04CrossDay(t *testing.T) {
	ctx, conn, cleanup := t03Setup(t)
	defer cleanup()

	traceID := pcommon.TraceID([16]byte{0x54, 0x30, 0x34, 0x63, 0x72, 0x6f, 0x73, 0x73, 0x64, 0x61, 0x79, 0x21, 0x21, 0x21, 0x21, 0x21})
	now := time.Now()

	writeSpan := func(spanID pcommon.SpanID, start time.Time, op string) {
		td := ptrace.NewTraces()
		rs := td.ResourceSpans().AppendEmpty()
		rs.Resource().Attributes().PutStr("service.name", "t04-cross")
		s := rs.ScopeSpans().AppendEmpty().Spans().AppendEmpty()
		s.SetTraceID(traceID)
		s.SetSpanID(spanID)
		s.SetName(op)
		s.SetStartTimestamp(pcommon.NewTimestampFromTime(start))
		s.SetEndTimestamp(pcommon.NewTimestampFromTime(start.Add(time.Millisecond)))
		_, err := ptraceotlp.NewGRPCClient(conn).Export(ctx, ptraceotlp.NewExportRequestFromTraces(td))
		require.NoError(t, err)
	}
	writeSpan(pcommon.SpanID([8]byte{1, 2, 3, 4, 5, 6, 7, 8}), now, "today-op")
	writeSpan(pcommon.SpanID([8]byte{8, 7, 6, 5, 4, 3, 2, 1}), now.Add(-48*time.Hour), "past-op")

	trClient := storagev2.NewTraceReaderClient(conn)
	got := readTrace(t, ctx, trClient, traceID)
	require.NotNil(t, got)

	count := 0
	ops := map[string]bool{}
	for _, rs := range got.GetResourceSpans() {
		for _, ss := range rs.GetScopeSpans() {
			for _, sp := range ss.GetSpans() {
				count++
				ops[sp.GetName()] = true
			}
		}
	}
	assert.Equal(t, 2, count, "cross-day trace must return all spans")
	assert.True(t, ops["today-op"] && ops["past-op"], "both days' spans returned")
}

// TestT04RebuildIdempotent: rebuilding the trace index from spans is idempotent
// and leaves GetTrace working.
func TestT04RebuildIdempotent(t *testing.T) {
	ctx, conn, cleanup := t03Setup(t)
	defer cleanup()

	traceID := pcommon.TraceID([16]byte{0x54, 0x30, 0x34, 0x72, 0x62, 0x6c, 0x64, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21})
	now := time.Now()
	td := ptrace.NewTraces()
	rs := td.ResourceSpans().AppendEmpty()
	rs.Resource().Attributes().PutStr("service.name", "t04-rebuild")
	s := rs.ScopeSpans().AppendEmpty().Spans().AppendEmpty()
	s.SetTraceID(traceID)
	s.SetSpanID(pcommon.SpanID([8]byte{1, 2, 3, 4, 5, 6, 7, 8}))
	s.SetName("rebuild-op")
	s.SetStartTimestamp(pcommon.NewTimestampFromTime(now))
	s.SetEndTimestamp(pcommon.NewTimestampFromTime(now.Add(time.Millisecond)))
	_, err := ptraceotlp.NewGRPCClient(conn).Export(ctx, ptraceotlp.NewExportRequestFromTraces(td))
	require.NoError(t, err)

	cfg := starrocks.Config{
		Host: os.Getenv("STARROCKS_HOST"), MySQLPort: envInt("STARROCKS_MYSQL_PORT", starrocks.DefaultMySQLPort),
		HTTPPort: envInt("STARROCKS_HTTP_PORT", starrocks.DefaultHTTPPort), User: envStr("STARROCKS_USER", starrocks.DefaultUser),
		Password: os.Getenv("STARROCKS_PASSWORD"), Database: envStr("STARROCKS_DATABASE", "jaeger"),
	}
	db, err := starrocks.NewDB(ctx, cfg)
	require.NoError(t, err)
	defer db.Close()

	startRange := now.Add(-72 * time.Hour).UnixNano()
	endRange := now.Add(time.Hour).UnixNano()
	require.NoError(t, starrocks.RebuildTraceIndex(ctx, db, starrocks.DefaultTenant, startRange, endRange))
	require.NoError(t, starrocks.RebuildTraceIndex(ctx, db, starrocks.DefaultTenant, startRange, endRange), "rebuild must be idempotent")

	trClient := storagev2.NewTraceReaderClient(conn)
	got := readTrace(t, ctx, trClient, traceID)
	require.NotNil(t, got)
	assert.Equal(t, "rebuild-op", firstProtoSpan(got).GetName())
}

// TestT04IndexDiagnostic: when the index points at a trace but its spans are
// gone (corrupt/stale index), GetTrace returns a diagnosable error instead of
// a silent empty trace.
func TestT04IndexDiagnostic(t *testing.T) {
	ctx, conn, cleanup := t03Setup(t)
	defer cleanup()

	traceID := pcommon.TraceID([16]byte{0x54, 0x30, 0x34, 0x64, 0x69, 0x61, 0x67, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21})
	now := time.Now()
	td := ptrace.NewTraces()
	rs := td.ResourceSpans().AppendEmpty()
	rs.Resource().Attributes().PutStr("service.name", "t04-diag")
	s := rs.ScopeSpans().AppendEmpty().Spans().AppendEmpty()
	s.SetTraceID(traceID)
	s.SetSpanID(pcommon.SpanID([8]byte{1, 2, 3, 4, 5, 6, 7, 8}))
	s.SetName("diag-op")
	s.SetStartTimestamp(pcommon.NewTimestampFromTime(now))
	s.SetEndTimestamp(pcommon.NewTimestampFromTime(now.Add(time.Millisecond)))
	_, err := ptraceotlp.NewGRPCClient(conn).Export(ctx, ptraceotlp.NewExportRequestFromTraces(td))
	require.NoError(t, err)

	trClient := storagev2.NewTraceReaderClient(conn)
	require.NotNil(t, readTrace(t, ctx, trClient, traceID), "span must be visible before corrupting index")

	cfg := starrocks.Config{
		Host: os.Getenv("STARROCKS_HOST"), MySQLPort: envInt("STARROCKS_MYSQL_PORT", starrocks.DefaultMySQLPort),
		HTTPPort: envInt("STARROCKS_HTTP_PORT", starrocks.DefaultHTTPPort), User: envStr("STARROCKS_USER", starrocks.DefaultUser),
		Password: os.Getenv("STARROCKS_PASSWORD"), Database: envStr("STARROCKS_DATABASE", "jaeger"),
	}
	db, err := starrocks.NewDB(ctx, cfg)
	require.NoError(t, err)
	defer db.Close()
	hi := int64(traceID[0])<<56 | int64(traceID[1])<<48 | int64(traceID[2])<<40 | int64(traceID[3])<<32 |
		int64(traceID[4])<<24 | int64(traceID[5])<<16 | int64(traceID[6])<<8 | int64(traceID[7])
	lo := int64(traceID[8])<<56 | int64(traceID[9])<<48 | int64(traceID[10])<<40 | int64(traceID[11])<<32 |
		int64(traceID[12])<<24 | int64(traceID[13])<<16 | int64(traceID[14])<<8 | int64(traceID[15])
	_, err = db.ExecContext(ctx, "DELETE FROM jaeger_spans WHERE tenant_id = ? AND trace_id_hi = ? AND trace_id_lo = ?",
		starrocks.DefaultTenant, hi, lo)
	require.NoError(t, err)

	// GetTrace now: index has days, spans gone -> diagnosable error (not silent empty).
	stream, err := trClient.GetTraces(ctx, &storagev2.GetTracesRequest{
		Query: []*storagev2.GetTraceParams{{TraceId: traceID[:]}},
	})
	require.NoError(t, err)
	_, recvErr := stream.Recv()
	assert.Error(t, recvErr, "inconsistent index must surface a diagnosable error, not a silent empty trace")
}
