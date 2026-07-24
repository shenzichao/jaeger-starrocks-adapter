package contract_test

import (
	"context"
	"os"
	"strings"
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

func TestT12Security(t *testing.T) {
	host := os.Getenv("STARROCKS_HOST")
	if host == "" {
		t.Skip("STARROCKS_HOST not set; skipping T12 security test")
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

	suffix := time.Now().Format("150405.000000")
	svcA := "t12-sec-A-" + suffix
	svcB := "t12-sec-B-" + suffix
	traceID := pcommon.TraceID([16]byte{0x54, 0x30, 0x31, 0x32, 0x73, 0x65, 0x63, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21})

	writeAsTenant := func(tenant, svc string, spanIDByte byte) {
		td := ptrace.NewTraces()
		rs := td.ResourceSpans().AppendEmpty()
		rs.Resource().Attributes().PutStr("service.name", svc)
		sp := rs.ScopeSpans().AppendEmpty().Spans().AppendEmpty()
		sp.SetTraceID(traceID)
		sp.SetSpanID(pcommon.SpanID([8]byte{spanIDByte, 1, 1, 1, 1, 1, 1, 1}))
		sp.SetName(svc + "-op")
		sp.SetStartTimestamp(pcommon.NewTimestampFromTime(time.Now()))
		sp.SetEndTimestamp(pcommon.NewTimestampFromTime(time.Now().Add(time.Millisecond)))
		tenantCtx := metadata.AppendToOutgoingContext(ctx, "x-tenant-id", tenant)
		_, err := ptraceotlp.NewGRPCClient(conn).Export(tenantCtx, ptraceotlp.NewExportRequestFromTraces(td))
		require.NoError(t, err)
	}
	writeAsTenant("tenant-T12-A", svcA, 0xA1)
	writeAsTenant("tenant-T12-B", svcB, 0xB1)

	trClient := storagev2.NewTraceReaderClient(conn)
	ctxA := metadata.AppendToOutgoingContext(ctx, "x-tenant-id", "tenant-T12-A")
	ctxB := metadata.AppendToOutgoingContext(ctx, "x-tenant-id", "tenant-T12-B")

	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		if readTrace(t, ctxA, trClient, traceID) != nil {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}

	gotA := readTrace(t, ctxA, trClient, traceID)
	require.NotNil(t, gotA)
	assert.Equal(t, svcA, protoServiceName(gotA))
	gotB := readTrace(t, ctxB, trClient, traceID)
	require.NotNil(t, gotB)
	assert.Equal(t, svcB, protoServiceName(gotB))

	svcsA, _ := trClient.GetServices(ctxA, &storagev2.GetServicesRequest{})
	assert.Contains(t, svcsA.GetServices(), svcA)
	assert.NotContains(t, svcsA.GetServices(), svcB)
	svcsB, _ := trClient.GetServices(ctxB, &storagev2.GetServicesRequest{})
	assert.Contains(t, svcsB.GetServices(), svcB)
	assert.NotContains(t, svcsB.GetServices(), svcA)

	opsA, _ := trClient.GetOperations(ctxA, &storagev2.GetOperationsRequest{Service: svcB})
	assert.Empty(t, opsA.GetOperations())
	opsB, _ := trClient.GetOperations(ctxB, &storagev2.GetOperationsRequest{Service: svcA})
	assert.Empty(t, opsB.GetOperations())

	idsA, _ := trClient.FindTraceIDs(ctxA, &storagev2.FindTraceIDsRequest{Query: &storagev2.TraceQueryParameters{ServiceName: svcA}})
	assert.NotEmpty(t, idsA.GetTraceIds())
	idsB, _ := trClient.FindTraceIDs(ctxB, &storagev2.FindTraceIDsRequest{Query: &storagev2.TraceQueryParameters{ServiceName: svcA}})
	assert.Empty(t, idsB.GetTraceIds())

	// Credential non-leakage: wrong-port adapter error must not contain password.
	badSrv, err := server.New(server.Config{
		GRPCAddr: "127.0.0.1:0", HTTPAddr: "127.0.0.1:0",
		StarRocks: starrocks.Config{
			Host: host, MySQLPort: envInt("STARROCKS_MYSQL_PORT", starrocks.DefaultMySQLPort),
			HTTPPort: 1, User: "root", Password: "super-secret-pw-t12",
			Database: envStr("STARROCKS_DATABASE", "jaeger"),
		}, StarRocksSet: true,
	})
	if err == nil {
		require.NoError(t, badSrv.Start())
		defer badSrv.Stop()
		badConn, _ := grpc.NewClient(badSrv.GRPCAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
		defer badConn.Close()
		td := ptrace.NewTraces()
		rs := td.ResourceSpans().AppendEmpty()
		rs.Resource().Attributes().PutStr("service.name", "t12-leak")
		sp := rs.ScopeSpans().AppendEmpty().Spans().AppendEmpty()
		sp.SetTraceID(pcommon.TraceID([16]byte{0x54, 0x30, 0x31, 0x32, 0x63, 0x72, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21}))
		sp.SetSpanID(pcommon.SpanID([8]byte{1, 2, 3, 4, 5, 6, 7, 8}))
		sp.SetName("leak-test")
		sp.SetStartTimestamp(pcommon.NewTimestampFromTime(time.Now()))
		sp.SetEndTimestamp(pcommon.NewTimestampFromTime(time.Now().Add(time.Millisecond)))
		_, exportErr := ptraceotlp.NewGRPCClient(badConn).Export(ctx, ptraceotlp.NewExportRequestFromTraces(td))
		if exportErr != nil {
			assert.False(t, strings.Contains(exportErr.Error(), "super-secret-pw-t12"),
				"error message must not contain the password")
		}
	}
}
