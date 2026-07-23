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
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestT10Dependencies(t *testing.T) {
	host := os.Getenv("STARROCKS_HOST")
	if host == "" {
		t.Skip("STARROCKS_HOST not set; skipping T10 test")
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
		StarRocks: srCfg, StarRocksSet: true,
	})
	require.NoError(t, err)
	require.NoError(t, srv.Start())
	defer srv.Stop()

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	conn, err := grpc.NewClient(srv.GRPCAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()

	now := time.Now()
	suffix := now.Format("150405.000000")
	svcA := "t10-A-" + suffix
	svcB := "t10-B-" + suffix
	svcC := "t10-C-" + suffix
	traceID := pcommon.TraceID([16]byte{0x54, 0x30, 0x31, 0x30, 0x64, 0x65, 0x70, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21})

	writeTwoSpanTrace := func(svc1 string, id1 pcommon.SpanID, svc2 string, id2 pcommon.SpanID, parentID pcommon.SpanID) {
		td := ptrace.NewTraces()
		rs1 := td.ResourceSpans().AppendEmpty()
		rs1.Resource().Attributes().PutStr("service.name", svc1)
		s1 := rs1.ScopeSpans().AppendEmpty().Spans().AppendEmpty()
		s1.SetTraceID(traceID)
		s1.SetSpanID(id1)
		s1.SetName(svc1 + "-op")
		s1.SetStartTimestamp(pcommon.NewTimestampFromTime(now))
		s1.SetEndTimestamp(pcommon.NewTimestampFromTime(now.Add(time.Millisecond)))
		rs2 := td.ResourceSpans().AppendEmpty()
		rs2.Resource().Attributes().PutStr("service.name", svc2)
		s2 := rs2.ScopeSpans().AppendEmpty().Spans().AppendEmpty()
		s2.SetTraceID(traceID)
		s2.SetSpanID(id2)
		s2.SetParentSpanID(parentID)
		s2.SetName(svc2 + "-op")
		s2.SetStartTimestamp(pcommon.NewTimestampFromTime(now.Add(time.Millisecond)))
		s2.SetEndTimestamp(pcommon.NewTimestampFromTime(now.Add(2 * time.Millisecond)))
		_, err := ptraceotlp.NewGRPCClient(conn).Export(ctx, ptraceotlp.NewExportRequestFromTraces(td))
		require.NoError(t, err)
	}

	writeTwoSpanTrace(svcA, pcommon.SpanID([8]byte{1, 0, 0, 0, 0, 0, 0, 0}), svcB, pcommon.SpanID([8]byte{2, 0, 0, 0, 0, 0, 0, 0}), pcommon.SpanID([8]byte{1, 0, 0, 0, 0, 0, 0, 0}))
	writeTwoSpanTrace(svcB, pcommon.SpanID([8]byte{3, 0, 0, 0, 0, 0, 0, 0}), svcC, pcommon.SpanID([8]byte{4, 0, 0, 0, 0, 0, 0, 0}), pcommon.SpanID([8]byte{3, 0, 0, 0, 0, 0, 0, 0}))
	writeTwoSpanTrace(svcA, pcommon.SpanID([8]byte{5, 0, 0, 0, 0, 0, 0, 0}), svcA, pcommon.SpanID([8]byte{6, 0, 0, 0, 0, 0, 0, 0}), pcommon.SpanID([8]byte{5, 0, 0, 0, 0, 0, 0, 0}))

	td4 := ptrace.NewTraces()
	rs4 := td4.ResourceSpans().AppendEmpty()
	rs4.Resource().Attributes().PutStr("service.name", svcC)
	s7 := rs4.ScopeSpans().AppendEmpty().Spans().AppendEmpty()
	s7.SetTraceID(traceID)
	s7.SetSpanID(pcommon.SpanID([8]byte{7, 0, 0, 0, 0, 0, 0, 0}))
	s7.SetName(svcC + "-op")
	s7.SetStartTimestamp(pcommon.NewTimestampFromTime(now))
	s7.SetEndTimestamp(pcommon.NewTimestampFromTime(now.Add(time.Millisecond)))
	_, err = ptraceotlp.NewGRPCClient(conn).Export(ctx, ptraceotlp.NewExportRequestFromTraces(td4))
	require.NoError(t, err)

	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		got := readTrace(t, ctx, storagev2.NewTraceReaderClient(conn), traceID)
		if got != nil {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}

	db, err := starrocks.NewDB(ctx, srCfg)
	require.NoError(t, err)
	defer db.Close()
	startRange := now.Add(-time.Hour).UnixNano()
	endRange := now.Add(time.Hour).UnixNano()
	require.NoError(t, starrocks.AggregateDependencies(ctx, db, starrocks.DefaultTenant, startRange, endRange))
	require.NoError(t, starrocks.AggregateDependencies(ctx, db, starrocks.DefaultTenant, startRange, endRange), "re-aggregation must be idempotent")

	depClient := storagev2.NewDependencyReaderClient(conn)
	depResp, err := depClient.GetDependencies(ctx, &storagev2.GetDependenciesRequest{
		StartTime: timestamppb.New(now.Add(-time.Hour)),
		EndTime:   timestamppb.New(now.Add(time.Hour)),
	})
	require.NoError(t, err)
	deps := depResp.GetDependencies()

	edgeSet := map[string]uint64{}
	for _, d := range deps {
		edgeSet[d.GetParent()+"->"+d.GetChild()] = d.GetCallCount()
	}
	assert.Contains(t, edgeSet, svcA+"->"+svcB, "cross-service edge A->B must exist")
	assert.Contains(t, edgeSet, svcB+"->"+svcC, "cross-service edge B->C must exist")
	assert.NotContains(t, edgeSet, svcA+"->"+svcA, "same-service must not produce a dependency edge")
	assert.Equal(t, uint64(1), edgeSet[svcA+"->"+svcB], "call_count must be 1 for A->B")
}
