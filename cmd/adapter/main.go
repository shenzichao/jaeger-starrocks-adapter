package main

import (
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/shenzichao/jaeger-starrocks-adapter/internal/server"
	"github.com/shenzichao/jaeger-starrocks-adapter/internal/storage/starrocks"
	"github.com/spf13/cobra"
	"github.com/spf13/viper"
)

func main() {
	if err := newRootCommand().Execute(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func newRootCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "jaeger-starrocks-adapter",
		Short: "Jaeger Remote Storage adapter backed by StarRocks",
		RunE:  run,
	}
	cmd.Flags().String("config", "", "path to the YAML config file")
	return cmd
}

func run(cmd *cobra.Command, _ []string) error {
	v := viper.NewWithOptions(viper.KeyDelimiter("."))
	v.SetEnvPrefix("ADAPTER")
	v.SetEnvKeyReplacer(strings.NewReplacer(".", "_"))
	v.AutomaticEnv()
	v.SetDefault("grpc.addr", ":17271")
	v.SetDefault("http.addr", ":14270")

	configPath, err := cmd.Flags().GetString("config")
	if err != nil {
		return err
	}
	if configPath != "" {
		v.SetConfigFile(configPath)
		if err := v.ReadInConfig(); err != nil {
			return fmt.Errorf("read config %s: %w", configPath, err)
		}
	}

	srvCfg := serverConfigFromViper(v)

	srv, err := server.New(srvCfg)
	if err != nil {
		return fmt.Errorf("build server: %w", err)
	}
	if err := srv.Start(); err != nil {
		return fmt.Errorf("start server: %w", err)
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh
	srv.Stop()
	return nil
}

func serverConfigFromViper(v *viper.Viper) server.Config {
	return server.Config{
		GRPCAddr:          v.GetString("grpc.addr"),
		HTTPAddr:          v.GetString("http.addr"),
		GRPCTLSCertFile:   v.GetString("grpc.tls.cert_file"),
		GRPCTLSKeyFile:    v.GetString("grpc.tls.key_file"),
		GRPCTLSCAFile:     v.GetString("grpc.tls.ca_file"),
		TrustTenantHeader: v.GetBool("tenant.trust_header"),
		StarRocks: starrocks.Config{
			Host:                        v.GetString("starrocks.host"),
			MySQLPort:                   v.GetInt("starrocks.mysql_port"),
			HTTPPort:                    v.GetInt("starrocks.http_port"),
			User:                        v.GetString("starrocks.user"),
			Password:                    v.GetString("starrocks.password"),
			Database:                    v.GetString("starrocks.database"),
			TagAllowlist:                v.GetStringSlice("starrocks.tag_allowlist"),
			SkipMigrate:                 v.GetBool("starrocks.skip_migrate"),
			WriteBatchMaxSpans:          v.GetInt("starrocks.write_batch_max_spans"),
			WriteBatchMaxBytes:          v.GetInt("starrocks.write_batch_max_bytes"),
			WriteFlushIntervalMS:        v.GetInt("starrocks.write_flush_interval_ms"),
			WriteMaxConcurrency:         v.GetInt("starrocks.write_max_concurrency"),
			WriteRequestTimeoutMS:       v.GetInt("starrocks.write_request_timeout_ms"),
			WriteMaxAttempts:            v.GetInt("starrocks.write_max_attempts"),
			WriteBackoffBaseMS:          v.GetInt("starrocks.write_backoff_base_ms"),
			RetentionDays:               v.GetInt("starrocks.retention_days"),
			DerivedRetentionDays:        v.GetInt("starrocks.derived_retention_days"),
			MaintenanceIntervalMinutes:  v.GetInt("starrocks.maintenance_interval_minutes"),
			DependencyLateWindowMinutes: v.GetInt("starrocks.dependency_late_window_minutes"),
			StarRocksTLSEnabled:         v.GetBool("starrocks.tls_enabled"),
			StarRocksTLSCAFile:          v.GetString("starrocks.tls_ca_file"),
			StreamLoadRedirectHosts:     v.GetStringSlice("starrocks.stream_load_redirect_hosts"),
			StreamLoadMaxRedirects:      v.GetInt("starrocks.stream_load_max_redirects"),
		},
		StarRocksSet: starRocksConfigured(v),
	}
}

func starRocksConfigured(v *viper.Viper) bool {
	if v.InConfig("starrocks") {
		return true
	}
	for _, key := range []string{
		"starrocks.host",
		"starrocks.mysql_port",
		"starrocks.http_port",
		"starrocks.user",
		"starrocks.database",
	} {
		if v.IsSet(key) {
			return true
		}
	}
	return false
}
