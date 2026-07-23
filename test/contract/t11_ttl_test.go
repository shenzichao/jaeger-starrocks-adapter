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

func TestT11TTL(t *testing.T) {
	host := os.Getenv("STARROCKS_HOST")
	if host == "" {
		t.Skip("STARROCKS_HOST not set; skipping T11 test")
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

	oldTime := time.Now().UTC().Add(-3 * 24 * time.Hour)
	traceID := pcommon.TraceID([16]byte{0x54, 0x30, 0x31, 0x31, 0x74, 0x74, 0x6c, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21})
	td := ptrace.NewTraces()
	rs := td.ResourceSpans().AppendEmpty()
	rs.Resource().Attributes().PutStr("service.name", "t11-ttl-svc")
	sp := rs.ScopeSpans().AppendEmpty().Spans().AppendEmpty()
	sp.SetTraceID(traceID)
	sp.SetSpanID(pcommon.SpanID([8]byte{1, 2, 3, 4, 5, 6, 7, 8}))
	sp.SetName("t11-old-op")
	sp.SetStartTimestamp(pcommon.NewTimestampFromTime(oldTime))
	sp.SetEndTimestamp(pcommon.NewTimestampFromTime(oldTime.Add(time.Millisecond)))
	_, err = ptraceotlp.NewGRPCClient(conn).Export(ctx, ptraceotlp.NewExportRequestFromTraces(td))
	require.NoError(t, err)

	trClient := storagev2.NewTraceReaderClient(conn)
	require.NotNil(t, readTrace(t, ctx, trClient, traceID), "trace must be visible before TTL")

	db, err := starrocks.NewDB(ctx, srCfg)
	require.NoError(t, err)
	defer db.Close()
	ttlCfg := starrocks.Config{RetentionDays: 1, DerivedRetentionDays: 1}
	result := starrocks.RunTTL(ctx, db, ttlCfg)
	t.Logf("TTL result: %+v errors=%v", result, result.Errors)
	assert.Empty(t, result.Errors, "TTL must not error")

	got := readTrace(t, ctx, trClient, traceID)
	assert.Nil(t, got, "expired trace must not be returned after TTL")
}
