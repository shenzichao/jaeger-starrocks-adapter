package server

import (
	"context"
	"fmt"
	"iter"
	"sync"
	"time"

	storagev2 "github.com/shenzichao/jaeger-starrocks-adapter/internal/proto/storagev2"
	"github.com/shenzichao/jaeger-starrocks-adapter/internal/storage/api/depstore"
	"github.com/shenzichao/jaeger-starrocks-adapter/internal/storage/api/tracestore"
	"github.com/shenzichao/jaeger-starrocks-adapter/internal/storage/starrocks"
	"go.opentelemetry.io/collector/pdata/ptrace"
)

// storageProxy lets the process expose health endpoints while StarRocks is
// unavailable without acknowledging writes that were never persisted. Once a
// later probe succeeds, Server installs a real Store atomically.
type storageProxy struct {
	mu      sync.RWMutex
	store   *starrocks.Store
	lastErr error
}

func (p *storageProxy) RunMaintenance(ctx context.Context, now time.Time) (starrocks.MaintenanceResult, error) {
	store, err := p.current()
	if err != nil {
		return starrocks.MaintenanceResult{}, err
	}
	return store.RunMaintenance(ctx, now), nil
}

func newStorageProxy(store *starrocks.Store, err error) *storageProxy {
	return &storageProxy{store: store, lastErr: err}
}

func (p *storageProxy) available() bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.store != nil
}

func (p *storageProxy) install(store *starrocks.Store) {
	p.mu.Lock()
	old := p.store
	p.store = store
	p.lastErr = nil
	p.mu.Unlock()
	if old != nil && old != store {
		old.Close()
	}
}

func (p *storageProxy) current() (*starrocks.Store, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.store != nil {
		return p.store, nil
	}
	if p.lastErr != nil {
		return nil, fmt.Errorf("%w: %v", tracestore.ErrUnavailable, p.lastErr)
	}
	return nil, tracestore.ErrUnavailable
}

func (p *storageProxy) Close() {
	p.mu.Lock()
	store := p.store
	p.store = nil
	p.mu.Unlock()
	if store != nil {
		store.Close()
	}
}

func (p *storageProxy) WriteTraces(ctx context.Context, td ptrace.Traces) error {
	store, err := p.current()
	if err != nil {
		return err
	}
	return store.WriteTraces(ctx, td)
}

func (p *storageProxy) GetTraces(ctx context.Context, params ...tracestore.GetTraceParams) iter.Seq2[[]ptrace.Traces, error] {
	store, err := p.current()
	if err != nil {
		return errorSeq[[]ptrace.Traces](err)
	}
	return store.GetTraces(ctx, params...)
}

func (p *storageProxy) GetServices(ctx context.Context) ([]string, error) {
	store, err := p.current()
	if err != nil {
		return nil, err
	}
	return store.GetServices(ctx)
}

func (p *storageProxy) GetOperations(ctx context.Context, q tracestore.OperationQueryParams) ([]tracestore.Operation, error) {
	store, err := p.current()
	if err != nil {
		return nil, err
	}
	return store.GetOperations(ctx, q)
}

func (p *storageProxy) FindTraces(ctx context.Context, q tracestore.TraceQueryParams) iter.Seq2[[]ptrace.Traces, error] {
	store, err := p.current()
	if err != nil {
		return errorSeq[[]ptrace.Traces](err)
	}
	return store.FindTraces(ctx, q)
}

func (p *storageProxy) FindTraceIDs(ctx context.Context, q tracestore.TraceQueryParams) iter.Seq2[[]tracestore.FoundTraceID, error] {
	store, err := p.current()
	if err != nil {
		return errorSeq[[]tracestore.FoundTraceID](err)
	}
	return store.FindTraceIDs(ctx, q)
}

func (p *storageProxy) GetDependencies(ctx context.Context, q depstore.QueryParameters) ([]*storagev2.Dependency, error) {
	store, err := p.current()
	if err != nil {
		return nil, err
	}
	return store.GetDependencies(ctx, q)
}

func errorSeq[T any](err error) iter.Seq2[T, error] {
	return func(yield func(T, error) bool) {
		var zero T
		yield(zero, err)
	}
}

var (
	_ tracestore.Reader = (*storageProxy)(nil)
	_ tracestore.Writer = (*storageProxy)(nil)
	_ depstore.Reader   = (*storageProxy)(nil)
)
