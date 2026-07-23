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

// TestT09KafkaEquivalence verifies that the Adapter's storage and read
// semantics are identical regardless of the ingestion path (direct OTLP vs
// Kafka->Ingester->OTLP). Since the Adapter is Kafka-unaware, this test
// writes the same trace data that the Kafka path would deliver (including
// at-least-once redelivery) and asserts the same contract results.
func TestT09KafkaEquivalence(t *testing.T) {
	host := os.Getenv("STARROCKS_HOST")
	if host == "" {
		t.Skip("STARROCKS_HOST not set; skipping T09 equivalence test")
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

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	conn, err := grpc.NewClient(srv.GRPCAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()

	traceID := pcommon.TraceID([16]byte{0x54, 0x30, 0x39, 0x6b, 0x61, 0x66, 0x6b, 0x61, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21})
	now := time.Now()
	td := ptrace.NewTraces()
	rs := td.ResourceSpans().AppendEmpty()
	rs.Resource().Attributes().PutStr("service.name", "t09-kafka-equiv-"+now.Format("150405"))
	sp := rs.ScopeSpans().AppendEmpty().Spans().AppendEmpty()
	sp.SetTraceID(traceID)
	sp.SetSpanID(pcommon.SpanID([8]byte{1, 2, 3, 4, 5, 6, 7, 8}))
	sp.SetName("t09-op")
	sp.SetStartTimestamp(pcommon.NewTimestampFromTime(now))
	sp.SetEndTimestamp(pcommon.NewTimestampFromTime(now.Add(time.Millisecond)))

	// Write twice (simulating at-least-once redelivery from Kafka).
	otlpClient := ptraceotlp.NewGRPCClient(conn)
	_, err = otlpClient.Export(ctx, ptraceotlp.NewExportRequestFromTraces(td))
	require.NoError(t, err)
	_, err = otlpClient.Export(ctx, ptraceotlp.NewExportRequestFromTraces(td))
	require.NoError(t, err, "redelivery must be idempotent")

	trClient := storagev2.NewTraceReaderClient(conn)
	got := readTrace(t, ctx, trClient, traceID)
	require.NotNil(t, got)
	count := 0
	for _, r := range got.GetResourceSpans() {
		for _, ss := range r.GetScopeSpans() {
			count += len(ss.GetSpans())
		}
	}
	assert.Equal(t, 1, count, "redelivery must not create duplicates")
}
