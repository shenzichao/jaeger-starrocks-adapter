package contract_test

import (
	"context"
	"io"
	"sort"
	"testing"
	"time"

	"github.com/shenzichao/jaeger-starrocks-adapter/internal/proto/storagev2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	v1 "go.opentelemetry.io/proto/otlp/trace/v1"
)

// TestT05FindTraces covers service-matches-any-span, same operation name,
// out-of-order writes, FindTraceIDs/FindTraces consistency, DESC ordering, and
// limit applied to the trace-ID set.
func TestT05FindTraces(t *testing.T) {
	ctx, conn, cleanup := t03Setup(t)
	defer cleanup()

	now := time.Now()
	trace1ID := pcommon.TraceID([16]byte{0x54, 0x30, 0x35, 0x74, 0x31, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21})
	trace2ID := pcommon.TraceID([16]byte{0x54, 0x30, 0x35, 0x74, 0x32, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21})

	write := func(traceID pcommon.TraceID, spanID pcommon.SpanID, svc, op string, start time.Time) {
		td := ptrace.NewTraces()
		rs := td.ResourceSpans().AppendEmpty()
		rs.Resource().Attributes().PutStr("service.name", svc)
		s := rs.ScopeSpans().AppendEmpty().Spans().AppendEmpty()
		s.SetTraceID(traceID)
		s.SetSpanID(spanID)
		s.SetName(op)
		s.SetStartTimestamp(pcommon.NewTimestampFromTime(start))
		s.SetEndTimestamp(pcommon.NewTimestampFromTime(start.Add(time.Millisecond)))
		_, err := ptraceotlp.NewGRPCClient(conn).Export(ctx, ptraceotlp.NewExportRequestFromTraces(td))
		require.NoError(t, err)
	}

	// Out-of-order: write the older trace first.
	write(trace2ID, pcommon.SpanID([8]byte{2, 2, 2, 2, 2, 2, 2, 2}), "svc-A", "op-Y", now.Add(-time.Hour))
	// trace1 is multi-service, same operation name on both spans.
	write(trace1ID, pcommon.SpanID([8]byte{1, 1, 1, 1, 1, 1, 1, 1}), "svc-A", "op-X", now)
	write(trace1ID, pcommon.SpanID([8]byte{1, 1, 1, 1, 1, 1, 1, 2}), "svc-B", "op-X", now.Add(time.Millisecond))

	trClient := storagev2.NewTraceReaderClient(conn)

	// Wait for the writes to clear Stream Load publish lag and become queryable.
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := trClient.FindTraceIDs(ctx, &storagev2.FindTraceIDsRequest{Query: &storagev2.TraceQueryParameters{ServiceName: "svc-A"}})
		if err == nil && len(resp.GetTraceIds()) >= 2 {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}

	// Service matches any span: svc-A hits both traces; svc-B hits only trace1.
	svcA := findTraceIDsViaTraces(t, ctx, trClient, &storagev2.TraceQueryParameters{ServiceName: "svc-A"})
	assert.Contains(t, svcA, trace1ID[:], "svc-A matches trace1 (has svc-A span)")
	assert.Contains(t, svcA, trace2ID[:], "svc-A matches trace2")
	svcB := findTraceIDsViaTraces(t, ctx, trClient, &storagev2.TraceQueryParameters{ServiceName: "svc-B"})
	assert.Contains(t, svcB, trace1ID[:], "svc-B matches trace1 (has svc-B span)")
	assert.NotContains(t, svcB, trace2ID[:], "svc-B does not match trace2")

	// Same operation name: op-X only on trace1.
	opX := findTraceIDsViaTraces(t, ctx, trClient, &storagev2.TraceQueryParameters{OperationName: "op-X"})
	require.Len(t, opX, 1)
	assert.Equal(t, trace1ID[:], opX[0])

	// DESC ordering by trace start: trace1 (now) before trace2 (now-1h).
	svcASorted := findTraceIDsViaTraces(t, ctx, trClient, &storagev2.TraceQueryParameters{ServiceName: "svc-A"})
	require.Len(t, svcASorted, 2)
	assert.Equal(t, trace1ID[:], svcASorted[0], "most recent trace first")
	assert.Equal(t, trace2ID[:], svcASorted[1])

	// FindTraceIDs returns the same set as FindTraces.
	idsResp, err := trClient.FindTraceIDs(ctx, &storagev2.FindTraceIDsRequest{Query: &storagev2.TraceQueryParameters{ServiceName: "svc-A"}})
	require.NoError(t, err)
	idSet := [][]byte{}
	for _, f := range idsResp.GetTraceIds() {
		idSet = append(idSet, f.GetTraceId())
	}
	sort.Slice(idSet, func(i, j int) bool { return string(idSet[i]) < string(idSet[j]) })
	svcAcopy := append([][]byte{}, svcA...)
	sort.Slice(svcAcopy, func(i, j int) bool { return string(svcAcopy[i]) < string(svcAcopy[j]) })
	assert.Equal(t, svcAcopy, idSet, "FindTraceIDs and FindTraces must agree")

	// Limit applied to the trace-ID set: search_depth=1 returns only trace1.
	limResp, err := trClient.FindTraceIDs(ctx, &storagev2.FindTraceIDsRequest{Query: &storagev2.TraceQueryParameters{ServiceName: "svc-A", SearchDepth: 1}})
	require.NoError(t, err)
	require.Len(t, limResp.GetTraceIds(), 1, "limit must truncate the trace-ID set")
	assert.Equal(t, trace1ID[:], limResp.GetTraceIds()[0].GetTraceId())
}

// findTraceIDsViaTraces calls FindTraces and returns distinct trace IDs in
// stream order (a trace with multiple spans is returned once).
func findTraceIDsViaTraces(t *testing.T, ctx context.Context, c storagev2.TraceReaderClient, q *storagev2.TraceQueryParameters) [][]byte {
	t.Helper()
	stream, err := c.FindTraces(ctx, &storagev2.FindTracesRequest{Query: q})
	require.NoError(t, err)
	seen := map[string]bool{}
	var ids [][]byte
	for {
		chunk, rerr := stream.Recv()
		if rerr == io.EOF {
			break
		}
		require.NoError(t, rerr)
		for _, tid := range traceIDsIn(chunk) {
			k := string(tid)
			if !seen[k] {
				seen[k] = true
				ids = append(ids, tid)
			}
		}
	}
	return ids
}

func traceIDsIn(td *v1.TracesData) [][]byte {
	var ids [][]byte
	for _, rs := range td.GetResourceSpans() {
		for _, ss := range rs.GetScopeSpans() {
			for _, sp := range ss.GetSpans() {
				ids = append(ids, sp.GetTraceId())
			}
		}
	}
	return ids
}
