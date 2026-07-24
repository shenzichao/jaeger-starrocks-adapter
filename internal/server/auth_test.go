package server

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"testing"

	"github.com/shenzichao/jaeger-starrocks-adapter/internal/storage/api/tracestore"
	"github.com/shenzichao/jaeger-starrocks-adapter/internal/storage/starrocks"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
)

func TestWithTrustedTenantRejectsUntrustedHeader(t *testing.T) {
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("x-tenant-id", "victim"))
	trusted := withTrustedTenant(ctx, false)
	md, ok := metadata.FromIncomingContext(trusted)
	require.True(t, ok)
	require.Equal(t, []string{starrocks.DefaultTenant}, md.Get("x-tenant-id"))
}

func TestWithTrustedTenantAcceptsExplicitGatewayMode(t *testing.T) {
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("x-tenant-id", "tenant-a"))
	trusted := withTrustedTenant(ctx, true)
	md, ok := metadata.FromIncomingContext(trusted)
	require.True(t, ok)
	require.Equal(t, []string{"tenant-a"}, md.Get("x-tenant-id"))
}

func TestWithTrustedTenantUsesVerifiedClientCertificateIdentity(t *testing.T) {
	tlsInfo := credentials.TLSInfo{State: tls.ConnectionState{
		PeerCertificates: []*x509.Certificate{{Subject: pkix.Name{CommonName: "tenant-mtls"}}},
	}}
	ctx := peer.NewContext(context.Background(), &peer.Peer{AuthInfo: tlsInfo})
	trusted := withTrustedTenant(ctx, false)
	md, ok := metadata.FromIncomingContext(trusted)
	require.True(t, ok)
	require.Equal(t, []string{"tenant-mtls"}, md.Get("x-tenant-id"))
}

func TestUnavailableStoreMapsToRetryableGRPCStatus(t *testing.T) {
	require.Equal(t, codes.Unavailable, codeForError(tracestore.ErrUnavailable))
	proxy := newStorageProxy(nil, context.DeadlineExceeded)
	err := proxy.WriteTraces(context.Background(), ptrace.NewTraces())
	require.ErrorIs(t, err, tracestore.ErrUnavailable)
}

func TestServerTLSRequiresCompleteKeyPair(t *testing.T) {
	_, err := serverTLSCredentials(Config{GRPCTLSCertFile: "cert.pem"})
	require.ErrorContains(t, err, "both grpc TLS cert and key")
}
