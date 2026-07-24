package main

import (
	"strings"
	"testing"

	"github.com/spf13/viper"
	"github.com/stretchr/testify/require"
)

func TestServerConfigFromEnvironmentIncludesProductionKnobs(t *testing.T) {
	t.Setenv("ADAPTER_STARROCKS_HOST", "starrocks")
	t.Setenv("ADAPTER_STARROCKS_WRITE_BATCH_MAX_SPANS", "321")
	t.Setenv("ADAPTER_STARROCKS_TLS_ENABLED", "true")
	t.Setenv("ADAPTER_GRPC_TLS_CERT_FILE", "/certs/server.crt")
	t.Setenv("ADAPTER_TENANT_TRUST_HEADER", "true")

	v := viper.NewWithOptions(viper.KeyDelimiter("."))
	v.SetEnvPrefix("ADAPTER")
	v.SetEnvKeyReplacer(strings.NewReplacer(".", "_"))
	v.AutomaticEnv()

	cfg := serverConfigFromViper(v)
	require.True(t, cfg.StarRocksSet)
	require.Equal(t, "starrocks", cfg.StarRocks.Host)
	require.Equal(t, 321, cfg.StarRocks.WriteBatchMaxSpans)
	require.True(t, cfg.StarRocks.StarRocksTLSEnabled)
	require.Equal(t, "/certs/server.crt", cfg.GRPCTLSCertFile)
	require.True(t, cfg.TrustTenantHeader)
}
