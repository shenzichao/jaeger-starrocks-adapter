package depstore

import (
	"context"
	"time"

	storagev2 "github.com/shenzichao/jaeger-starrocks-adapter/internal/proto/storagev2"
)

type QueryParameters struct {
	StartTime time.Time
	EndTime   time.Time
}

type Reader interface {
	GetDependencies(context.Context, QueryParameters) ([]*storagev2.Dependency, error)
}
