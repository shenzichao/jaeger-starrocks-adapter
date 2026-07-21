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

	srvCfg := server.Config{
		GRPCAddr: v.GetString("grpc.addr"),
		HTTPAddr: v.GetString("http.addr"),
		StarRocks: starrocks.Config{
			Host:      v.GetString("starrocks.host"),
			MySQLPort: v.GetInt("starrocks.mysql_port"),
			HTTPPort:  v.GetInt("starrocks.http_port"),
			User:      v.GetString("starrocks.user"),
			Password:  v.GetString("starrocks.password"),
			Database:  v.GetString("starrocks.database"),
		},
		StarRocksSet: v.IsSet("starrocks"),
	}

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
