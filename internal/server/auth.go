package server

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"strings"
	"unicode"

	"github.com/shenzichao/jaeger-starrocks-adapter/internal/storage/starrocks"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
)

func serverTLSCredentials(cfg Config) (credentials.TransportCredentials, error) {
	if cfg.GRPCTLSCertFile == "" || cfg.GRPCTLSKeyFile == "" {
		return nil, errors.New("both grpc TLS cert and key are required")
	}
	cert, err := tls.LoadX509KeyPair(cfg.GRPCTLSCertFile, cfg.GRPCTLSKeyFile)
	if err != nil {
		return nil, fmt.Errorf("load key pair: %w", err)
	}
	tlsConfig := &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{cert},
	}
	if cfg.GRPCTLSCAFile != "" {
		pem, err := os.ReadFile(cfg.GRPCTLSCAFile)
		if err != nil {
			return nil, fmt.Errorf("read client CA: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, errors.New("client CA file contains no valid certificates")
		}
		tlsConfig.ClientCAs = pool
		tlsConfig.ClientAuth = tls.RequireAndVerifyClientCert
	}
	return credentials.NewTLS(tlsConfig), nil
}

func tenantUnaryInterceptor(trustHeader bool) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		return handler(withTrustedTenant(ctx, trustHeader), req)
	}
}

func tenantStreamInterceptor(trustHeader bool) grpc.StreamServerInterceptor {
	return func(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		return handler(srv, &tenantServerStream{
			ServerStream: stream,
			ctx:          withTrustedTenant(stream.Context(), trustHeader),
		})
	}
}

type tenantServerStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s *tenantServerStream) Context() context.Context { return s.ctx }

func withTrustedTenant(ctx context.Context, trustHeader bool) context.Context {
	tenant := ""
	md, _ := metadata.FromIncomingContext(ctx)
	md = md.Copy()
	if trustHeader {
		if values := md.Get("x-tenant-id"); len(values) > 0 {
			tenant = normalizeTenant(values[0])
		}
	} else if p, ok := peer.FromContext(ctx); ok {
		if tlsInfo, ok := p.AuthInfo.(credentials.TLSInfo); ok && len(tlsInfo.State.PeerCertificates) > 0 {
			tenant = normalizeTenant(tlsInfo.State.PeerCertificates[0].Subject.CommonName)
		}
	}
	if tenant == "" {
		tenant = starrocks.DefaultTenant
	}
	md.Set("x-tenant-id", tenant)
	ctx = metadata.NewIncomingContext(ctx, md)
	return starrocks.ContextWithTenant(ctx, tenant)
}

func normalizeTenant(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" || len(raw) > 64 {
		return ""
	}
	for _, r := range raw {
		if unicode.IsLetter(r) || unicode.IsDigit(r) || strings.ContainsRune("._:-", r) {
			continue
		}
		return ""
	}
	return raw
}
