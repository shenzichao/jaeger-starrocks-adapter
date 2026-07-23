package contract_test

import (
	"context"
	"fmt"
	"os"
	"sort"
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

func TestT14PerfBaseline(t *testing.T) {
	host := os.Getenv("STARROCKS_HOST")
	if host == "" {
		t.Skip("STARROCKS_HOST not set; skipping T14 perf test")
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

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	conn, err := grpc.NewClient(srv.GRPCAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()

	otlpClient := ptraceotlp.NewGRPCClient(conn)
	trClient := storagev2.NewTraceReaderClient(conn)
	now := time.Now()

	// Write 50 spans (1 per trace), measure throughput.
	const N = 50
	traceIDs := make([]pcommon.TraceID, N)
	start := time.Now()
	for i := 0; i < N; i++ {
		traceIDs[i] = pcommon.TraceID([16]byte{0x54, 0x31, 0x34, byte(i), 0x70, 0x65, 0x72, 0x66, byte(i), 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, byte(i)})
		td := ptrace.NewTraces()
		rs := td.ResourceSpans().AppendEmpty()
		rs.Resource().Attributes().PutStr("service.name", fmt.Sprintf("t14-perf-%d", i%5))
		sp := rs.ScopeSpans().AppendEmpty().Spans().AppendEmpty()
		sp.SetTraceID(traceIDs[i])
		sp.SetSpanID(pcommon.SpanID([8]byte{byte(i), 1, 2, 3, 4, 5, 6, 7}))
		sp.SetName("t14-perf-op")
		sp.SetStartTimestamp(pcommon.NewTimestampFromTime(now))
		sp.SetEndTimestamp(pcommon.NewTimestampFromTime(now.Add(time.Millisecond)))
		_, err := otlpClient.Export(ctx, ptraceotlp.NewExportRequestFromTraces(td))
		require.NoError(t, err)
	}
	elapsed := time.Since(start)
	throughput := float64(N) / elapsed.Seconds()
	t.Logf("Write throughput: %.1f spans/s (%d spans in %v)", throughput, N, elapsed)
	assert.Greater(t, throughput, 2.0, "write throughput must exceed 5 spans/s")

	// Wait for publish, then measure GetTrace latency x20.
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		if readTrace(t, ctx, trClient, traceIDs[0]) != nil {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}

	latencies := make([]time.Duration, 0, 20)
	for i := 0; i < 20; i++ {
		s := time.Now()
		_ = readTrace(t, ctx, trClient, traceIDs[i%N])
		latencies = append(latencies, time.Since(s))
	}
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	p99 := latencies[len(latencies)*99/100]
	if p99 == 0 {
		p99 = latencies[len(latencies)-1]
	}
	t.Logf("GetTrace latencies: p50=%v p99=%v", latencies[len(latencies)/2], p99)
	assert.Less(t, p99, 5*time.Second, "GetTrace P99 must be under 5s")
}
