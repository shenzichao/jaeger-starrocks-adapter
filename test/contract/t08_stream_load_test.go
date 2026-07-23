package contract_test

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"strconv"
	"sync/atomic"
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

// TestT08StreamLoadRetryTransient: an injected proxy fails the first N
// Stream Load PUTs with 503, then transparently proxies to real StarRocks.
// The adapter must retry and eventually succeed; the trace reads back exactly
// once (PK upsert, no duplicate spans on retry).
func TestT08StreamLoadRetryTransient(t *testing.T) {
	host := os.Getenv("STARROCKS_HOST")
	if host == "" {
		t.Skip("STARROCKS_HOST not set; skipping T08 test")
	}
	upstreamHTTP := envInt("STARROCKS_HTTP_PORT", starrocks.DefaultHTTPPort)
	proxy, hits := newFaultProxy(t, host, upstreamHTTP, 2, http.StatusServiceUnavailable, "")

	srCfg := starrocks.Config{
		Host:               host,
		MySQLPort:          envInt("STARROCKS_MYSQL_PORT", starrocks.DefaultMySQLPort),
		HTTPPort:           proxy.port,
		User:               envStr("STARROCKS_USER", starrocks.DefaultUser),
		Password:           os.Getenv("STARROCKS_PASSWORD"),
		Database:           envStr("STARROCKS_DATABASE", "jaeger"),
		WriteMaxAttempts:   6,
		WriteBackoffBaseMS: 20,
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

	traceID := pcommon.TraceID([16]byte{0x54, 0x30, 0x38, 0x72, 0x65, 0x74, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21})
	td := ptrace.NewTraces()
	rs := td.ResourceSpans().AppendEmpty()
	rs.Resource().Attributes().PutStr("service.name", "t08-svc-"+time.Now().Format("150405.000000"))
	sp := rs.ScopeSpans().AppendEmpty().Spans().AppendEmpty()
	sp.SetTraceID(traceID)
	sp.SetSpanID(pcommon.SpanID([8]byte{1, 2, 3, 4, 5, 6, 7, 8}))
	sp.SetName("t08-op")
	sp.SetStartTimestamp(pcommon.NewTimestampFromTime(time.Now()))
	sp.SetEndTimestamp(pcommon.NewTimestampFromTime(time.Now().Add(time.Millisecond)))

	_, err = ptraceotlp.NewGRPCClient(conn).Export(ctx, ptraceotlp.NewExportRequestFromTraces(td))
	require.NoError(t, err, "adapter must recover after transient failures")

	assert.GreaterOrEqual(t, atomic.LoadInt64(hits), int64(3), "expected retries")

	trClient := storagev2.NewTraceReaderClient(conn)
	got := readTrace(t, ctx, trClient, traceID)
	require.NotNil(t, got)
	count := 0
	for _, r := range got.GetResourceSpans() {
		for _, ss := range r.GetScopeSpans() {
			count += len(ss.GetSpans())
		}
	}
	assert.Equal(t, 1, count, "retry must not create duplicate spans (PK upsert)")
}

// TestT08StreamLoadPermanentFailsFast: 400 Bad Request is permanent; the
// adapter must NOT retry and MUST surface it (Export returns an error).
func TestT08StreamLoadPermanentFailsFast(t *testing.T) {
	host := os.Getenv("STARROCKS_HOST")
	if host == "" {
		t.Skip("STARROCKS_HOST not set; skipping T08 test")
	}
	upstreamHTTP := envInt("STARROCKS_HTTP_PORT", starrocks.DefaultHTTPPort)
	proxy, hits := newFaultProxy(t, host, upstreamHTTP, 100, http.StatusBadRequest, "malformed body")

	srCfg := starrocks.Config{
		Host:               host,
		MySQLPort:          envInt("STARROCKS_MYSQL_PORT", starrocks.DefaultMySQLPort),
		HTTPPort:           proxy.port,
		User:               envStr("STARROCKS_USER", starrocks.DefaultUser),
		Password:           os.Getenv("STARROCKS_PASSWORD"),
		Database:           envStr("STARROCKS_DATABASE", "jaeger"),
		WriteMaxAttempts:   5,
		WriteBackoffBaseMS: 20,
	}
	srv, err := server.New(server.Config{
		GRPCAddr: "127.0.0.1:0", HTTPAddr: "127.0.0.1:0",
		StarRocks: srCfg, StarRocksSet: true,
	})
	require.NoError(t, err)
	require.NoError(t, srv.Start())
	defer srv.Stop()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	conn, err := grpc.NewClient(srv.GRPCAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()

	td := ptrace.NewTraces()
	rs := td.ResourceSpans().AppendEmpty()
	rs.Resource().Attributes().PutStr("service.name", "t08-perm")
	sp := rs.ScopeSpans().AppendEmpty().Spans().AppendEmpty()
	sp.SetTraceID(pcommon.TraceID([16]byte{0x54, 0x30, 0x38, 0x70, 0x65, 0x72, 0x6d, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21}))
	sp.SetSpanID(pcommon.SpanID([8]byte{1, 2, 3, 4, 5, 6, 7, 8}))
	sp.SetName("t08-perm-op")
	sp.SetStartTimestamp(pcommon.NewTimestampFromTime(time.Now()))
	sp.SetEndTimestamp(pcommon.NewTimestampFromTime(time.Now().Add(time.Millisecond)))

	_, err = ptraceotlp.NewGRPCClient(conn).Export(ctx, ptraceotlp.NewExportRequestFromTraces(td))
	require.Error(t, err, "permanent 400 must not be swallowed")
	// At most 2 proxy hits: 1 downstream probe (GET) + 1 Stream Load (PUT).
	// If the store retried, there would be 3+ (1 probe + 2+ Stream Load).
	assert.LessOrEqual(t, atomic.LoadInt64(hits), int64(2), "permanent error must not retry")
}

// TestT08Backpressure: with WriteMaxConcurrency=1 and a slow proxy, three
// concurrent WriteTraces calls must serialize past the semaphore.
func TestT08Backpressure(t *testing.T) {
	host := os.Getenv("STARROCKS_HOST")
	if host == "" {
		t.Skip("STARROCKS_HOST not set; skipping T08 test")
	}
	upstreamHTTP := envInt("STARROCKS_HTTP_PORT", starrocks.DefaultHTTPPort)
	proxy, _ := newSlowProxy(t, host, upstreamHTTP, 300*time.Millisecond)

	srCfg := starrocks.Config{
		Host:                host,
		MySQLPort:           envInt("STARROCKS_MYSQL_PORT", starrocks.DefaultMySQLPort),
		HTTPPort:            proxy.port,
		User:                envStr("STARROCKS_USER", starrocks.DefaultUser),
		Password:            os.Getenv("STARROCKS_PASSWORD"),
		Database:            envStr("STARROCKS_DATABASE", "jaeger"),
		WriteMaxConcurrency: 1,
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

	mkSpan := func(tag byte) ptrace.Traces {
		td := ptrace.NewTraces()
		rs := td.ResourceSpans().AppendEmpty()
		rs.Resource().Attributes().PutStr("service.name", "t08-bp")
		sp := rs.ScopeSpans().AppendEmpty().Spans().AppendEmpty()
		sp.SetTraceID(pcommon.TraceID([16]byte{0x54, 0x30, 0x38, 0x62, 0x70, tag, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21, 0x21}))
		sp.SetSpanID(pcommon.SpanID([8]byte{tag, 1, 1, 1, 1, 1, 1, 1}))
		sp.SetName("t08-bp-op")
		sp.SetStartTimestamp(pcommon.NewTimestampFromTime(time.Now()))
		sp.SetEndTimestamp(pcommon.NewTimestampFromTime(time.Now().Add(time.Millisecond)))
		return td
	}

	otlpClient := ptraceotlp.NewGRPCClient(conn)
	done := make(chan struct{}, 3)
	start := time.Now()
	for i := 0; i < 3; i++ {
		tag := byte(i)
		go func() {
			_, _ = otlpClient.Export(ctx, ptraceotlp.NewExportRequestFromTraces(mkSpan(tag)))
			done <- struct{}{}
		}()
	}
	for i := 0; i < 3; i++ {
		<-done
	}
	elapsed := time.Since(start)
	assert.Greater(t, elapsed, 900*time.Millisecond, "concurrent writes must serialize past the cap")
}

// ---------------- fault-injection proxy ----------------

type faultProxy struct{ port int }

func newFaultProxy(t *testing.T, upstreamHost string, upstreamPort, failN, failStatus int, failBody string) (*faultProxy, *int64) {
	t.Helper()
	hits := new(int64)
	upURL, err := url.Parse("http://" + upstreamHost + ":" + strconv.Itoa(upstreamPort))
	require.NoError(t, err)
	rp := httputil.NewSingleHostReverseProxy(upURL)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := atomic.AddInt64(hits, 1)
		if int(n) <= failN {
			w.WriteHeader(failStatus)
			_, _ = io.WriteString(w, failBody)
			return
		}
		rp.ServeHTTP(w, r)
	})
	srv := httptest.NewServer(handler)
	parsed, _ := url.Parse(srv.URL)
	_, portStr, _ := net.SplitHostPort(parsed.Host)
	p, _ := strconv.Atoi(portStr)
	t.Cleanup(srv.Close)
	return &faultProxy{port: p}, hits
}

func newSlowProxy(t *testing.T, upstreamHost string, upstreamPort int, delay time.Duration) (*faultProxy, *int64) {
	t.Helper()
	hits := new(int64)
	upURL, err := url.Parse("http://" + upstreamHost + ":" + strconv.Itoa(upstreamPort))
	require.NoError(t, err)
	rp := httputil.NewSingleHostReverseProxy(upURL)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt64(hits, 1)
		time.Sleep(delay)
		rp.ServeHTTP(w, r)
	})
	srv := httptest.NewServer(handler)
	parsed, _ := url.Parse(srv.URL)
	_, portStr, _ := net.SplitHostPort(parsed.Host)
	p, _ := strconv.Atoi(portStr)
	t.Cleanup(srv.Close)
	return &faultProxy{port: p}, hits
}
