package contract_test

import (
	"context"
	"net/http"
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
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	grpchealth "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
)

// TestGRPCRoundTrip is the always-on public-protocol seam: it boots the adapter
// while StarRocks is unavailable and proves that the wire path reports
// retryable failures instead of false success.
func TestGRPCRoundTrip(t *testing.T) {
	srv, err := server.New(server.Config{
		GRPCAddr:     "127.0.0.1:0",
		HTTPAddr:     "127.0.0.1:0",
		StarRocks:    starrocks.Config{Host: "127.0.0.1", MySQLPort: 9030, HTTPPort: 8030, User: "root"},
		StarRocksSet: true,
	})
	require.NoError(t, err)
	require.NoError(t, srv.Start())
	t.Cleanup(srv.Stop)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)

	conn, err := grpc.NewClient(srv.GRPCAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	// Write via the public OTLP TraceService surface.
	otlpClient := ptraceotlp.NewGRPCClient(conn)
	_, err = otlpClient.Export(ctx, ptraceotlp.NewExportRequestFromTraces(sampleTraces()))
	require.Equal(t, codes.Unavailable, status.Code(err),
		"an unavailable backing store must never acknowledge an unpersisted write")

	// Read via the Jaeger TraceReader surface.
	trClient := storagev2.NewTraceReaderClient(conn)

	_, err = trClient.GetServices(ctx, &storagev2.GetServicesRequest{})
	require.Equal(t, codes.Unavailable, status.Code(err))

	_, err = trClient.GetOperations(ctx, &storagev2.GetOperationsRequest{Service: "sample-svc"})
	require.Equal(t, codes.Unavailable, status.Code(err))

	_, err = trClient.FindTraceIDs(ctx, &storagev2.FindTraceIDsRequest{Query: &storagev2.TraceQueryParameters{}})
	require.Equal(t, codes.Unavailable, status.Code(err))

	// FindTraceSummaries MUST return codes.Unimplemented, not an empty success.
	summaryStream, err := trClient.FindTraceSummaries(ctx, &storagev2.FindTraceSummariesRequest{Query: &storagev2.TraceQueryParameters{}})
	require.NoError(t, err)
	_, recvErr := summaryStream.Recv()
	st, ok := status.FromError(recvErr)
	require.True(t, ok)
	assert.Equal(t, codes.Unimplemented, st.Code())

	// DependencyReader surface.
	depClient := storagev2.NewDependencyReaderClient(conn)
	_, err = depClient.GetDependencies(ctx, &storagev2.GetDependenciesRequest{})
	require.Equal(t, codes.Unavailable, status.Code(err))

	// gRPC health reflects that storage-backed services cannot currently serve.
	healthClient := grpchealth.NewHealthClient(conn)
	hcResp, err := healthClient.Check(ctx, &grpchealth.HealthCheckRequest{Service: "jaeger.storage.v2.TraceReader"})
	require.NoError(t, err)
	assert.Equal(t, grpchealth.HealthCheckResponse_NOT_SERVING, hcResp.GetStatus())

	// HTTP liveness endpoint is distinct from downstream readiness.
	liveResp, err := http.Get("http://" + srv.HTTPAddr() + "/healthz/live")
	require.NoError(t, err)
	assert.Equal(t, http.StatusOK, liveResp.StatusCode)
	_ = liveResp.Body.Close()
}

func sampleTraces() ptrace.Traces {
	td := ptrace.NewTraces()
	rs := td.ResourceSpans().AppendEmpty()
	rs.Resource().Attributes().PutStr("service.name", "sample-svc")
	ils := rs.ScopeSpans().AppendEmpty()
	span := ils.Spans().AppendEmpty()
	span.SetName("sample-operation")
	span.SetTraceID(pcommon.TraceID([16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}))
	span.SetSpanID(pcommon.SpanID([8]byte{1, 2, 3, 4, 5, 6, 7, 8}))
	return td
}
