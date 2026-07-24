package tracestore

import (
	"context"
	"errors"
	"iter"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
)

// ErrInvalidSpan is returned by WriteTraces when a span has a zero trace ID or
// span ID. Callers should map it to gRPC codes.InvalidArgument.
var ErrInvalidSpan = errors.New("tracestore: span has zero trace ID or span ID")

// ErrUnavailable indicates that the backing store cannot currently satisfy the
// request. Wire adapters should expose it as a retryable transport status.
var ErrUnavailable = errors.New("tracestore: backing store unavailable")

var (
	ErrRejected         = errors.New("tracestore: request rejected by backing store")
	ErrPermissionDenied = errors.New("tracestore: backing store permission denied")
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
