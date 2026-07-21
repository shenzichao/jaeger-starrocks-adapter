package tracestore

import (
	"context"
	"iter"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
)

type GetTraceParams struct {
	TraceID pcommon.TraceID
	Start   time.Time
	End     time.Time
}

type TraceQueryParams struct {
	ServiceName   string
	OperationName string
	Attributes    pcommon.Map
	StartTimeMin  time.Time
	StartTimeMax  time.Time
	DurationMin   time.Duration
	DurationMax   time.Duration
	SearchDepth   int
}

type FoundTraceID struct {
	TraceID pcommon.TraceID
	Start   time.Time
	End     time.Time
}

type OperationQueryParams struct {
	ServiceName string
	SpanKind    string
}

type Operation struct {
	Name     string
	SpanKind string
}

type Reader interface {
	GetTraces(context.Context, ...GetTraceParams) iter.Seq2[[]ptrace.Traces, error]
	GetServices(context.Context) ([]string, error)
	GetOperations(context.Context, OperationQueryParams) ([]Operation, error)
	FindTraces(context.Context, TraceQueryParams) iter.Seq2[[]ptrace.Traces, error]
	FindTraceIDs(context.Context, TraceQueryParams) iter.Seq2[[]FoundTraceID, error]
}

type Writer interface {
	WriteTraces(context.Context, ptrace.Traces) error
}
