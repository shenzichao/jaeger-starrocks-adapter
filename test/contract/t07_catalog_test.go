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
	"google.golang.org/grpc/metadata"
)

func TestT07Catalog(t *testing.T) {
	host := os.Getenv("STARROCKS_HOST")
	if host == "" {
		t.Skip("STARROCKS_HOST not set; skipping T07 catalog test")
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
	defer srv.Stop()

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	conn, err := grpc.NewClient(srv.GRPCAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()

	// Per-run service names avoid cross-session collisions.
	suffix := time.Now().Format("150405.000000")
	svcA := "t07-svc-A-" + suffix
	svcB := "t07-svc-B-" + suffix
	svcOther := "t07-svc-O-" + suffix

	writeSpan := func(mdCtx context.Context, service, op string, kind ptrace.SpanKind, start time.Time, traceIDByte byte) {
		td := ptrace.NewTraces()
		rs := td.ResourceSpans().AppendEmpty()
		rs.Resource().Attributes().PutStr("service.name", service)
		s := rs.ScopeSpans().AppendEmpty().Spans().AppendEmpty()
		s.SetTraceID(pcommon.TraceID([16]byte{0x54, 0x30, 0x37, traceIDByte, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21}))
		s.SetSpanID(pcommon.SpanID([8]byte{traceIDByte, 1, 1, 1, 1, 1, 1, 1}))
		s.SetName(op)
		s.SetKind(kind)
		s.SetStartTimestamp(pcommon.NewTimestampFromTime(start))
		s.SetEndTimestamp(pcommon.NewTimestampFromTime(start.Add(time.Millisecond)))
		_, err := ptraceotlp.NewGRPCClient(conn).Export(mdCtx, ptraceotlp.NewExportRequestFromTraces(td))
		require.NoError(t, err)
	}

	now := time.Now()

	// Default tenant: two services, mix of operations and kinds. Write "op-1" on
	// svcA twice with an out-of-order arrival to prove dedup.
	writeSpan(ctx, svcA, "op-1", ptrace.SpanKindServer, now, 0x01)
	writeSpan(ctx, svcA, "op-1", ptrace.SpanKindServer, now.Add(-time.Minute), 0x02)
	writeSpan(ctx, svcA, "op-2", ptrace.SpanKindClient, now, 0x03)
	writeSpan(ctx, svcB, "op-1", ptrace.SpanKindServer, now, 0x04)

	// Different tenant: only svcOther.
	otherCtx := metadata.AppendToOutgoingContext(ctx, "x-tenant-id", "tenant-T07-other")
	writeSpan(otherCtx, svcOther, "op-only", ptrace.SpanKindInternal, now, 0x05)

	trClient := storagev2.NewTraceReaderClient(conn)

	// Wait for catalog visibility.
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := trClient.GetServices(ctx, &storagev2.GetServicesRequest{})
		if err == nil && sliceContains(resp.GetServices(), svcA) && sliceContains(resp.GetServices(), svcB) {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}

	// (a) GetServices under default tenant sees svcA + svcB, NOT svcOther.
	svcResp, err := trClient.GetServices(ctx, &storagev2.GetServicesRequest{})
	require.NoError(t, err)
	svcs := svcResp.GetServices()
	assert.Contains(t, svcs, svcA)
	assert.Contains(t, svcs, svcB)
	assert.NotContains(t, svcs, svcOther, "other tenant's service must not appear")

	// (b) GetServices under the other tenant sees svcOther, NOT svcA/svcB.
	otherResp, err := trClient.GetServices(otherCtx, &storagev2.GetServicesRequest{})
	require.NoError(t, err)
	otherSvcs := otherResp.GetServices()
	assert.Contains(t, otherSvcs, svcOther)
	assert.NotContains(t, otherSvcs, svcA)
	assert.NotContains(t, otherSvcs, svcB)

	// (c) GetOperations for svcA: op-1 (server), op-2 (client); no duplicates.
	opsResp, err := trClient.GetOperations(ctx, &storagev2.GetOperationsRequest{Service: svcA})
	require.NoError(t, err)
	ops := opsResp.GetOperations()
	require.NotEmpty(t, ops)
	opCount := map[string]int{}
	kinds := map[string]string{}
	for _, o := range ops {
		opCount[o.GetName()]++
		if kinds[o.GetName()] == "" {
			kinds[o.GetName()] = o.GetSpanKind()
		}
	}
	assert.Equal(t, 1, opCount["op-1"], "op-1 must appear once despite duplicate writes")
	assert.Equal(t, 1, opCount["op-2"], "op-2 must appear once")
	assert.Equal(t, "server", kinds["op-1"])
	assert.Equal(t, "client", kinds["op-2"])

	// (d) GetOperations filtered by span_kind.
	serverOnly, err := trClient.GetOperations(ctx, &storagev2.GetOperationsRequest{Service: svcA, SpanKind: "server"})
	require.NoError(t, err)
	for _, o := range serverOnly.GetOperations() {
		assert.Equal(t, "server", o.GetSpanKind())
	}
	names := map[string]bool{}
	for _, o := range serverOnly.GetOperations() {
		names[o.GetName()] = true
	}
	assert.True(t, names["op-1"])
	assert.False(t, names["op-2"], "client op must not appear when filtering by span_kind=server")

	// (e) Cross-tenant GetOperations isolation.
	otherOps, err := trClient.GetOperations(otherCtx, &storagev2.GetOperationsRequest{Service: svcA})
	require.NoError(t, err)
	assert.Empty(t, otherOps.GetOperations(), "other tenant must not see svcA operations")
}

func sliceContains(hay []string, needle string) bool {
	for _, s := range hay {
		if s == needle {
			return true
		}
	}
	return false
}
