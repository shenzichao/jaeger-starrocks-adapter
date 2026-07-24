package server

import (
	"context"
	"errors"

	storagev2 "github.com/shenzichao/jaeger-starrocks-adapter/internal/proto/storagev2"
	"github.com/shenzichao/jaeger-starrocks-adapter/internal/storage/api/depstore"
	"github.com/shenzichao/jaeger-starrocks-adapter/internal/storage/api/tracestore"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	v1 "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Handler implements the three gRPC services exposed by the adapter on a single
// grpc.Server: the OTLP TraceService (writes), the Jaeger TraceReader (reads),
// and the Jaeger DependencyReader (dependency reads). It delegates through the
// storage seam so downstream reconnection does not affect the wire layer.
type Handler struct {
	storagev2.UnimplementedTraceReaderServer
	storagev2.UnimplementedDependencyReaderServer
	ptraceotlp.UnimplementedGRPCServer

	traceReader tracestore.Reader
	traceWriter tracestore.Writer
	depReader   depstore.Reader
}

func NewHandler(traceReader tracestore.Reader, traceWriter tracestore.Writer, depReader depstore.Reader) *Handler {
	return &Handler{
		traceReader: traceReader,
		traceWriter: traceWriter,
		depReader:   depReader,
	}
}

// Export is the OTLP TraceService write surface.
func (h *Handler) Export(ctx context.Context, req ptraceotlp.ExportRequest) (ptraceotlp.ExportResponse, error) {
	if err := h.traceWriter.WriteTraces(ctx, req.Traces()); err != nil {
		return ptraceotlp.NewExportResponse(), status.Error(codeForError(err), err.Error())
	}
	return ptraceotlp.NewExportResponse(), nil
}

func (h *Handler) GetServices(ctx context.Context, _ *storagev2.GetServicesRequest) (*storagev2.GetServicesResponse, error) {
	services, err := h.traceReader.GetServices(ctx)
	if err != nil {
		return nil, status.Error(codeForError(err), err.Error())
	}
	return &storagev2.GetServicesResponse{Services: services}, nil
}

func (h *Handler) GetOperations(ctx context.Context, req *storagev2.GetOperationsRequest) (*storagev2.GetOperationsResponse, error) {
	ops, err := h.traceReader.GetOperations(ctx, tracestore.OperationQueryParams{
		ServiceName: req.GetService(),
		SpanKind:    req.GetSpanKind(),
	})
	if err != nil {
		return nil, status.Error(codeForError(err), err.Error())
	}
	out := make([]*storagev2.Operation, 0, len(ops))
	for _, op := range ops {
		out = append(out, &storagev2.Operation{Name: op.Name, SpanKind: op.SpanKind})
	}
	return &storagev2.GetOperationsResponse{Operations: out}, nil
}

func (h *Handler) FindTraceIDs(ctx context.Context, req *storagev2.FindTraceIDsRequest) (*storagev2.FindTraceIDsResponse, error) {
	var ids []*storagev2.FoundTraceID
	for batch, err := range h.traceReader.FindTraceIDs(ctx, toTraceQueryParams(req.GetQuery())) {
		if err != nil {
			return nil, status.Error(codeForError(err), err.Error())
		}
		for _, found := range batch {
			ids = append(ids, &storagev2.FoundTraceID{
				TraceId: found.TraceID[:],
				Start:   timestamppb.New(found.Start),
				End:     timestamppb.New(found.End),
			})
		}
	}
	return &storagev2.FindTraceIDsResponse{TraceIds: ids}, nil
}

func (h *Handler) GetTraces(req *storagev2.GetTracesRequest, srv grpc.ServerStreamingServer[v1.TracesData]) error {
	ctx := srv.Context()
	params := make([]tracestore.GetTraceParams, 0, len(req.GetQuery()))
	for _, p := range req.GetQuery() {
		params = append(params, toGetTraceParams(p))
	}
	for batch, err := range h.traceReader.GetTraces(ctx, params...) {
		if err != nil {
			return status.Error(codeForError(err), err.Error())
		}
		for _, td := range batch {
			chunk, err := ptraceToTracesData(td)
			if err != nil {
				return status.Error(codes.Internal, err.Error())
			}
			if err := srv.Send(chunk); err != nil {
				return err
			}
		}
	}
	return nil
}

func (h *Handler) FindTraces(req *storagev2.FindTracesRequest, srv grpc.ServerStreamingServer[v1.TracesData]) error {
	ctx := srv.Context()
	for batch, err := range h.traceReader.FindTraces(ctx, toTraceQueryParams(req.GetQuery())) {
		if err != nil {
			return status.Error(codeForError(err), err.Error())
		}
		for _, td := range batch {
			chunk, err := ptraceToTracesData(td)
			if err != nil {
				return status.Error(codes.Internal, err.Error())
			}
			if err := srv.Send(chunk); err != nil {
				return err
			}
		}
	}
	return nil
}

// FindTraceSummaries is intentionally not overridden: the embedded
// UnimplementedTraceReaderServer returns codes.Unimplemented, which is the
// contract a remote storage backend must honor when it does not implement the
// optional summary RPC.

func (h *Handler) GetDependencies(ctx context.Context, req *storagev2.GetDependenciesRequest) (*storagev2.GetDependenciesResponse, error) {
	params := depstore.QueryParameters{}
	if ts := req.GetStartTime(); ts != nil {
		params.StartTime = ts.AsTime()
	}
	if ts := req.GetEndTime(); ts != nil {
		params.EndTime = ts.AsTime()
	}
	deps, err := h.depReader.GetDependencies(ctx, params)
	if err != nil {
		return nil, status.Error(codeForError(err), err.Error())
	}
	return &storagev2.GetDependenciesResponse{Dependencies: deps}, nil
}

func codeForError(err error) codes.Code {
	switch {
	case errors.Is(err, tracestore.ErrInvalidSpan):
		return codes.InvalidArgument
	case errors.Is(err, tracestore.ErrRejected):
		return codes.InvalidArgument
	case errors.Is(err, tracestore.ErrPermissionDenied):
		return codes.PermissionDenied
	case errors.Is(err, tracestore.ErrUnavailable):
		return codes.Unavailable
	case errors.Is(err, context.Canceled):
		return codes.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		return codes.DeadlineExceeded
	default:
		return codes.Internal
	}
}

func toTraceQueryParams(q *storagev2.TraceQueryParameters) tracestore.TraceQueryParams {
	params := tracestore.TraceQueryParams{
		ServiceName:   q.GetServiceName(),
		OperationName: q.GetOperationName(),
		Attributes:    pcommon.NewMap(),
		SearchDepth:   int(q.GetSearchDepth()),
	}
	if ts := q.GetStartTimeMin(); ts != nil {
		params.StartTimeMin = ts.AsTime()
	}
	if ts := q.GetStartTimeMax(); ts != nil {
		params.StartTimeMax = ts.AsTime()
	}
	if d := q.GetDurationMin(); d != nil {
		params.DurationMin = d.AsDuration()
	}
	if d := q.GetDurationMax(); d != nil {
		params.DurationMax = d.AsDuration()
	}
	// Copy attribute filters into the pcommon.Map with types preserved so the
	// store can perform typed equality (see tagAndJoin).
	for _, kv := range q.GetAttributes() {
		key := kv.GetKey()
		if key == "" {
			continue
		}
		switch v := kv.GetValue().GetValue().(type) {
		case *storagev2.AnyValue_StringValue:
			params.Attributes.PutStr(key, v.StringValue)
		case *storagev2.AnyValue_IntValue:
			params.Attributes.PutInt(key, v.IntValue)
		case *storagev2.AnyValue_DoubleValue:
			params.Attributes.PutDouble(key, v.DoubleValue)
		case *storagev2.AnyValue_BoolValue:
			params.Attributes.PutBool(key, v.BoolValue)
		}
	}
	return params
}
