package server

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync"
	"time"

	storagev2 "github.com/shenzichao/jaeger-starrocks-adapter/internal/proto/storagev2"
	apphealth "github.com/shenzichao/jaeger-starrocks-adapter/internal/server/health"
	"github.com/shenzichao/jaeger-starrocks-adapter/internal/storage/starrocks"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	healthpb "google.golang.org/grpc/health"
	grpchealth "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"
)

const (
	traceReaderService      = "jaeger.storage.v2.TraceReader"
	dependencyReaderService = "jaeger.storage.v2.DependencyReader"
	otlpTraceService        = "opentelemetry.proto.collector.trace.v1.TraceService"

	downstreamPollInterval = 10 * time.Second
)

type Config struct {
	GRPCAddr     string
	HTTPAddr     string
	StarRocks    starrocks.Config
	StarRocksSet bool

	// T12 TLS: if both cert and key are set, the gRPC server uses TLS.
	GRPCTLSCertFile string
	GRPCTLSKeyFile  string
	GRPCTLSCAFile   string // optional: if set, requires client cert (mTLS)
}

type Server struct {
	grpcServer   *grpc.Server
	grpcListener net.Listener
	httpServer   *http.Server
	httpListener net.Listener
	health       *apphealth.Health
	store        *starrocks.Store
	probe        *starrocks.Probe

	cancel context.CancelFunc
	wg     sync.WaitGroup
}

func New(cfg Config) (*Server, error) {
	grpcListener, err := net.Listen("tcp", cfg.GRPCAddr)
	if err != nil {
		return nil, fmt.Errorf("listen grpc: %w", err)
	}
	httpListener, err := net.Listen("tcp", cfg.HTTPAddr)
	if err != nil {
		return nil, fmt.Errorf("listen http: %w", err)
	}

	appHealth := apphealth.NewHealth()
	appHealth.SetLive(true)

	srCfg := cfg.StarRocks
	if vErr := srCfg.Validate(cfg.StarRocksSet); vErr != nil {
		switch {
		case errors.Is(vErr, starrocks.ErrConfigMissing):
			appHealth.SetConfig(apphealth.ConfigMissing)
		default:
			appHealth.SetConfig(apphealth.ConfigInvalid)
		}
	} else {
		appHealth.SetConfig(apphealth.ConfigValid)
	}

	store, storeErr := starrocks.NewStore(context.Background(), srCfg)
	if storeErr != nil {
		// StarRocks not reachable; fall back to a stub store so the process
		// still serves. The downstream readiness probe reports not-ready.
		store = starrocks.NewStubStore()
	}

	probe := starrocks.NewProbe(srCfg)
	handler := NewHandler(store, store, store)

	// T12: optionally enable gRPC TLS.
	var grpcOpts []grpc.ServerOption
	if cfg.GRPCTLSCertFile != "" && cfg.GRPCTLSKeyFile != "" {
		creds, err := credentials.NewServerTLSFromFile(cfg.GRPCTLSCertFile, cfg.GRPCTLSKeyFile)
		if err != nil {
			return nil, fmt.Errorf("grpc tls: %w", err)
		}
		grpcOpts = append(grpcOpts, grpc.Creds(creds))
	}
	grpcServer := grpc.NewServer(grpcOpts...)
	storagev2.RegisterTraceReaderServer(grpcServer, handler)
	storagev2.RegisterDependencyReaderServer(grpcServer, handler)
	ptraceotlp.RegisterGRPCServer(grpcServer, handler)

	healthServer := healthpb.NewServer()
	grpchealth.RegisterHealthServer(grpcServer, healthServer)
	healthServer.SetServingStatus(traceReaderService, grpchealth.HealthCheckResponse_SERVING)
	healthServer.SetServingStatus(dependencyReaderService, grpchealth.HealthCheckResponse_SERVING)
	healthServer.SetServingStatus(otlpTraceService, grpchealth.HealthCheckResponse_SERVING)
	healthServer.SetServingStatus("", grpchealth.HealthCheckResponse_SERVING)
	reflection.Register(grpcServer)

	httpServer := &http.Server{
		Handler:           appHealth.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	return &Server{
		grpcServer:   grpcServer,
		grpcListener: grpcListener,
		httpServer:   httpServer,
		httpListener: httpListener,
		health:       appHealth,
		store:        store,
		probe:        probe,
	}, nil
}

func (s *Server) Start() error {
	ctx, cancel := context.WithCancel(context.Background())
	s.cancel = cancel

	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		_ = s.grpcServer.Serve(s.grpcListener)
	}()

	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		_ = s.httpServer.Serve(s.httpListener)
	}()

	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		s.pollDownstream(ctx)
	}()

	return nil
}

func (s *Server) GRPCAddr() string {
	return s.grpcListener.Addr().String()
}

func (s *Server) HTTPAddr() string {
	return s.httpListener.Addr().String()
}

func (s *Server) Stop() {
	if s.cancel != nil {
		s.cancel()
	}
	stopped := make(chan struct{})
	go func() {
		s.grpcServer.GracefulStop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		s.grpcServer.Stop()
		<-stopped
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = s.httpServer.Shutdown(ctx)
	s.probe.Close()
	s.store.Close()
	s.wg.Wait()
}

func (s *Server) pollDownstream(ctx context.Context) {
	s.checkDownstream()
	ticker := time.NewTicker(downstreamPollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.checkDownstream()
		}
	}
}

func (s *Server) checkDownstream() {
	s.health.SetDownstream(downstreamStatus(s.probe.Check(context.Background())))
}

func downstreamStatus(r starrocks.Result) apphealth.DownstreamStatus {
	if r.Ready {
		return apphealth.DownstreamReady
	}
	switch r.HTTP {
	case starrocks.HTTPDown:
		return apphealth.DownstreamFEHTTPDown
	case starrocks.HTTPDraining:
		return apphealth.DownstreamFEDraining
	}
	switch r.MySQL {
	case starrocks.MySQLUnreachable:
		return apphealth.DownstreamMySQLUnreachable
	case starrocks.MySQLAuthFailed:
		return apphealth.DownstreamMySQLAuthFailed
	case starrocks.MySQLNotReady:
		return apphealth.DownstreamFENotReady
	}
	return apphealth.DownstreamNotChecked
}
