package starrocks

import (
	"context"
	"iter"

	"github.com/shenzichao/jaeger-starrocks-adapter/internal/proto/storagev2"
	"github.com/shenzichao/jaeger-starrocks-adapter/internal/storage/api/depstore"
	"github.com/shenzichao/jaeger-starrocks-adapter/internal/storage/api/tracestore"
	"go.opentelemetry.io/collector/pdata/ptrace"
)

type Store struct{}

func NewStore() *Store {
	return &Store{}
}

func (*Store) WriteTraces(context.Context, ptrace.Traces) error {
	return nil
}

func (*Store) GetTraces(context.Context, ...tracestore.GetTraceParams) iter.Seq2[[]ptrace.Traces, error] {
	return emptySeq[[]ptrace.Traces]()
}

func (*Store) GetServices(context.Context) ([]string, error) {
	return nil, nil
}

func (*Store) GetOperations(context.Context, tracestore.OperationQueryParams) ([]tracestore.Operation, error) {
	return nil, nil
}

func (*Store) FindTraces(context.Context, tracestore.TraceQueryParams) iter.Seq2[[]ptrace.Traces, error] {
	return emptySeq[[]ptrace.Traces]()
}

func (*Store) FindTraceIDs(context.Context, tracestore.TraceQueryParams) iter.Seq2[[]tracestore.FoundTraceID, error] {
	return emptySeq[[]tracestore.FoundTraceID]()
}

func (*Store) GetDependencies(context.Context, depstore.QueryParameters) ([]*storagev2.Dependency, error) {
	return nil, nil
}

func emptySeq[T any]() iter.Seq2[T, error] {
	return func(func(T, error) bool) {}
}

var (
	_ tracestore.Reader = (*Store)(nil)
	_ tracestore.Writer = (*Store)(nil)
	_ depstore.Reader   = (*Store)(nil)
)
