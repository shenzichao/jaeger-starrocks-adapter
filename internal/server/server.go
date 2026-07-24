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
	_ "google.golang.org/grpc/encoding/gzip"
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

	// TrustTenantHeader is only for deployments where a trusted authenticated
	// gateway strips and injects x-tenant-id. Without it, client-supplied tenant
	// metadata is ignored; verified mTLS certificate CN is used when available.
	TrustTenantHeader bool
}

type Server struct {
	grpcServer   *grpc.Server
	grpcListener net.Listener
	httpServer   *http.Server
	httpListener net.Listener
	health       *apphealth.Health
	store        *storageProxy
	probe        *starrocks.Probe
	starrocksCfg starrocks.Config
	grpcHealth   *healthpb.Server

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
		_ = grpcListener.Close()
		return nil, fmt.Errorf("listen http: %w", err)
	}
	cleanupListeners := true
	defer func() {
		if cleanupListeners {
			_ = grpcListener.Close()
			_ = httpListener.Close()
		}
	}()

	appHealth := apphealth.NewHealth()
	appHealth.SetLive(true)

	srCfg := cfg.StarRocks
	var configErr error
	if vErr := srCfg.Validate(cfg.StarRocksSet); vErr != nil {
		configErr = vErr
		switch {
		case errors.Is(vErr, starrocks.ErrConfigMissing):
			appHealth.SetConfig(apphealth.ConfigMissing)
		default:
			appHealth.SetConfig(apphealth.ConfigInvalid)
		}
	} else {
		appHealth.SetConfig(apphealth.ConfigValid)
	}

	var (
		store    *starrocks.Store
		storeErr = configErr
	)
	if configErr == nil {
		connectCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		store, storeErr = starrocks.NewStore(connectCtx, srCfg)
		cancel()
	}
	storeProxy := newStorageProxy(store, storeErr)

	probe := starrocks.NewProbe(srCfg)
	handler := NewHandler(storeProxy, storeProxy, storeProxy)

	grpcOpts := []grpc.ServerOption{
		grpc.ChainUnaryInterceptor(tenantUnaryInterceptor(cfg.TrustTenantHeader)),
		grpc.ChainStreamInterceptor(tenantStreamInterceptor(cfg.TrustTenantHeader)),
	}
	if cfg.GRPCTLSCertFile != "" || cfg.GRPCTLSKeyFile != "" || cfg.GRPCTLSCAFile != "" {
		creds, err := serverTLSCredentials(cfg)
		if err != nil {
			probe.Close()
			storeProxy.Close()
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
	setGRPCStorageHealth(healthServer, storeProxy.available())
	reflection.Register(grpcServer)

	httpServer := &http.Server{
		Handler:           appHealth.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	server := &Server{
		grpcServer:   grpcServer,
		grpcListener: grpcListener,
		httpServer:   httpServer,
		httpListener: httpListener,
		health:       appHealth,
		store:        storeProxy,
		probe:        probe,
		starrocksCfg: srCfg,
		grpcHealth:   healthServer,
	}
	cleanupListeners = false
	return server, nil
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

	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		s.pollMaintenance(ctx)
	}()

	return nil
}

func (s *Server) pollMaintenance(ctx context.Context) {
	interval := time.Duration(s.starrocksCfg.MaintenanceIntervalMinutes) * time.Minute
	if interval <= 0 {
		interval = time.Hour
	}
	// Retry availability/failures on a short cadence, while successful runs are
	// governed by the configured interval. This also runs maintenance promptly
	// after startup or a downstream reconnection.
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	nextRun := time.Time{}
	run := func(now time.Time) {
		if !nextRun.IsZero() && now.Before(nextRun) {
			return
		}
		runCtx, cancel := context.WithTimeout(ctx, interval)
		result, err := s.store.RunMaintenance(runCtx, now)
		cancel()
		if err == nil && len(result.Errors) == 0 {
			nextRun = now.Add(interval)
		}
	}
	run(time.Now())
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			run(now)
		}
	}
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
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	result := s.probe.Check(ctx)
	if result.Ready && !s.store.available() && s.health.Status().Config == apphealth.ConfigValid {
		store, err := starrocks.NewStore(ctx, s.starrocksCfg)
		if err != nil {
			result.Ready = false
			result.MySQL = starrocks.MySQLNotReady
		} else {
			s.store.install(store)
		}
	}
	s.health.SetDownstream(downstreamStatus(result))
	setGRPCStorageHealth(s.grpcHealth, result.Ready && s.store.available())
}

func setGRPCStorageHealth(server *healthpb.Server, serving bool) {
	state := grpchealth.HealthCheckResponse_NOT_SERVING
	if serving {
		state = grpchealth.HealthCheckResponse_SERVING
	}
	server.SetServingStatus(traceReaderService, state)
	server.SetServingStatus(dependencyReaderService, state)
	server.SetServingStatus(otlpTraceService, state)
	server.SetServingStatus("", state)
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
