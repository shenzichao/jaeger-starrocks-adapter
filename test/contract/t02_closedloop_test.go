package contract_test

import (
	"bytes"
	"context"
	"io"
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
	v1 "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// TestT02ClosedLoop covers the T02 acceptance: one OTLP write, one GetTrace
// read by trace ID (lossless trace/span ID round-trip), and an idempotent
// migration re-run that leaves the data intact.
func TestT02ClosedLoop(t *testing.T) {
	host := os.Getenv("STARROCKS_HOST")
	if host == "" {
		t.Skip("STARROCKS_HOST not set; skipping T02 closed-loop test")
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
		GRPCAddr:     "127.0.0.1:0",
		HTTPAddr:     "127.0.0.1:0",
		StarRocks:    srCfg,
		StarRocksSet: true,
	})
	require.NoError(t, err)
	require.NoError(t, srv.Start())
	t.Cleanup(srv.Stop)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(cancel)

	conn, err := grpc.NewClient(srv.GRPCAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	traceID := pcommon.TraceID([16]byte{
		0x54, 0x30, 0x32, 0x63, 0x6c, 0x6f, 0x73, 0x65,
		0x64, 0x6c, 0x6f, 0x6f, 0x70, 0x21, 0x21, 0x21,
	})
	spanID := pcommon.SpanID([8]byte{1, 2, 3, 4, 5, 6, 7, 8})

	start := time.Now()
	td := ptrace.NewTraces()
	rs := td.ResourceSpans().AppendEmpty()
	rs.Resource().Attributes().PutStr("service.name", "t02-svc")
	span := rs.ScopeSpans().AppendEmpty().Spans().AppendEmpty()
	span.SetName("t02-op")
	span.SetTraceID(traceID)
	span.SetSpanID(spanID)
	span.SetStartTimestamp(pcommon.NewTimestampFromTime(start))
	span.SetEndTimestamp(pcommon.NewTimestampFromTime(start.Add(time.Millisecond)))

	// 1. Write via the public OTLP TraceService surface.
	otlpClient := ptraceotlp.NewGRPCClient(conn)
	_, err = otlpClient.Export(ctx, ptraceotlp.NewExportRequestFromTraces(td))
	require.NoError(t, err)

	// 2. Read back by trace ID (retry briefly for Stream Load publish latency).
	trClient := storagev2.NewTraceReaderClient(conn)
	got := readTrace(t, ctx, trClient, traceID)
	require.NotNil(t, got, "trace not found after write")

	require.NotEmpty(t, got.GetResourceSpans())
	rspan := firstProtoSpan(got)
	require.NotNil(t, rspan, "no span in returned trace")
	assert.True(t, bytes.Equal(traceID[:], rspan.GetTraceId()), "trace ID round-trip")
	assert.True(t, bytes.Equal(spanID[:], rspan.GetSpanId()), "span ID round-trip")
	assert.Equal(t, "t02-op", rspan.GetName())
	assert.Equal(t, "t02-svc", protoServiceName(got))

	// 3. Idempotent migration re-run via a direct DB connection.
	db, err := starrocks.NewDB(ctx, srCfg)
	require.NoError(t, err)
	defer db.Close()
	require.NoError(t, starrocks.Migrate(ctx, db), "migration re-run must be idempotent")

	// 4. Data still intact after re-run.
	got2 := readTrace(t, ctx, trClient, traceID)
	require.NotNil(t, got2, "trace must survive migration re-run")
	rspan2 := firstProtoSpan(got2)
	assert.True(t, bytes.Equal(spanID[:], rspan2.GetSpanId()), "span ID after re-run")
}

func readTrace(t *testing.T, ctx context.Context, c storagev2.TraceReaderClient, traceID pcommon.TraceID) *v1.TracesData {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		stream, err := c.GetTraces(ctx, &storagev2.GetTracesRequest{
			Query: []*storagev2.GetTraceParams{{TraceId: traceID[:]}},
		})
		if err != nil {
			time.Sleep(500 * time.Millisecond)
			continue
		}
		var found *v1.TracesData
		for {
			chunk, rerr := stream.Recv()
			if rerr == io.EOF {
				break
			}
			if rerr != nil {
				t.Fatalf("GetTraces recv: %v", rerr)
			}
			found = chunk
		}
		if found != nil && len(found.GetResourceSpans()) > 0 {
			return found
		}
		time.Sleep(500 * time.Millisecond)
	}
	return nil
}

func firstProtoSpan(td *v1.TracesData) *v1.Span {
	for _, rs := range td.GetResourceSpans() {
		for _, ss := range rs.GetScopeSpans() {
			if len(ss.GetSpans()) > 0 {
				return ss.GetSpans()[0]
			}
		}
	}
	return nil
}

func protoServiceName(td *v1.TracesData) string {
	for _, rs := range td.GetResourceSpans() {
		for _, kv := range rs.GetResource().GetAttributes() {
			if kv.GetKey() == "service.name" {
				return kv.GetValue().GetStringValue()
			}
		}
	}
	return ""
}
