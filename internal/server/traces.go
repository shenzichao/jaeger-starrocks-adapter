package server

import (
	storagev2 "github.com/shenzichao/jaeger-starrocks-adapter/internal/proto/storagev2"
	"github.com/shenzichao/jaeger-starrocks-adapter/internal/storage/api/tracestore"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	v1 "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"
)

// ptraceToTracesData converts the pdata in-memory trace model to the OTLP proto
// TracesData streamed by the Jaeger TraceReader RPCs. TracesData and the OTLP
// ExportTraceServiceRequest share an identical wire layout (a single repeated
// ResourceSpans field), so we marshal the export request and unmarshal straight
// into TracesData without an intermediate type.
func ptraceToTracesData(td ptrace.Traces) (*v1.TracesData, error) {
	data, err := ptraceotlp.NewExportRequestFromTraces(td).MarshalProto()
	if err != nil {
		return nil, err
	}
	out := &v1.TracesData{}
	if err := proto.Unmarshal(data, out); err != nil {
		return nil, err
	}
	return out, nil
}

func toGetTraceParams(p *storagev2.GetTraceParams) tracestore.GetTraceParams {
	params := tracestore.GetTraceParams{}
	if tid := p.GetTraceId(); len(tid) > 0 {
		var traceID pcommon.TraceID
		copy(traceID[:], tid)
		params.TraceID = traceID
	}
	if ts := p.GetStartTime(); ts != nil {
		params.Start = ts.AsTime()
	}
	if ts := p.GetEndTime(); ts != nil {
		params.End = ts.AsTime()
	}
	return params
}
