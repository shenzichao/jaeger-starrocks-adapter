package server

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	v1 "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"
)

func TestPtraceToTracesDataRoundTrip(t *testing.T) {
	traceID := pcommon.TraceID([16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16})
	spanID := pcommon.SpanID([8]byte{1, 2, 3, 4, 5, 6, 7, 8})

	td := ptrace.NewTraces()
	rs := td.ResourceSpans().AppendEmpty()
	rs.Resource().Attributes().PutStr("service.name", "svc-a")
	span := rs.ScopeSpans().AppendEmpty().Spans().AppendEmpty()
	span.SetName("op-a")
	span.SetTraceID(traceID)
	span.SetSpanID(spanID)
	span.Attributes().PutStr("http.method", "GET")

	protoTd, err := ptraceToTracesData(td)
	require.NoError(t, err)
	require.Len(t, protoTd.ResourceSpans, 1)

	// Round-trip back to ptrace.Traces via the identical OTLP wire format.
	data, err := proto.Marshal(protoTd)
	require.NoError(t, err)
	req := ptraceotlp.NewExportRequest()
	require.NoError(t, req.UnmarshalProto(data))
	back := req.Traces()

	require.Equal(t, 1, back.SpanCount())
	found := firstSpan(back)
	require.Equal(t, traceID, found.TraceID())
	require.Equal(t, spanID, found.SpanID())
	require.Equal(t, "op-a", found.Name())
	method, ok := found.Attributes().Get("http.method")
	require.True(t, ok)
	require.Equal(t, "GET", method.Str())

	svc, ok := back.ResourceSpans().At(0).Resource().Attributes().Get("service.name")
	require.True(t, ok)
	require.Equal(t, "svc-a", svc.Str())
}

func TestPtraceToTracesDataEmpty(t *testing.T) {
	protoTd, err := ptraceToTracesData(ptrace.NewTraces())
	require.NoError(t, err)
	require.Empty(t, protoTd.GetResourceSpans())
}

// guard against accidental nil returns that would panic streaming callers.
func TestPtraceToTracesDataNeverNil(t *testing.T) {
	protoTd, err := ptraceToTracesData(ptrace.NewTraces())
	require.NoError(t, err)
	require.NotNil(t, protoTd)
	var _ *v1.TracesData = protoTd
}

func firstSpan(td ptrace.Traces) ptrace.Span {
	for i := 0; i < td.ResourceSpans().Len(); i++ {
		rs := td.ResourceSpans().At(i)
		for j := 0; j < rs.ScopeSpans().Len(); j++ {
			spans := rs.ScopeSpans().At(j).Spans()
			for k := 0; k < spans.Len(); k++ {
				return spans.At(k)
			}
		}
	}
	return ptrace.NewSpan()
}
