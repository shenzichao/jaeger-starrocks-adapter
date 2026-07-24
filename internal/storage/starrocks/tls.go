package starrocks

import (
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"fmt"
	"os"
	"sync"

	"github.com/go-sql-driver/mysql"
)

var registeredMySQLTLS sync.Map

func starRocksTLSConfig(cfg Config) (*tls.Config, error) {
	tlsConfig := &tls.Config{
		MinVersion: tls.VersionTLS12,
		ServerName: cfg.Host,
	}
	if cfg.StarRocksTLSCAFile == "" {
		return tlsConfig, nil
	}
	pem, err := os.ReadFile(cfg.StarRocksTLSCAFile)
	if err != nil {
		return nil, fmt.Errorf("read StarRocks TLS CA: %w", err)
	}
	pool, err := x509.SystemCertPool()
	if err != nil || pool == nil {
		pool = x509.NewCertPool()
	}
	if !pool.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("StarRocks TLS CA file contains no valid certificates")
	}
	tlsConfig.RootCAs = pool
	return tlsConfig, nil
}

func mysqlTLSParameter(cfg Config) (string, error) {
	if !cfg.StarRocksTLSEnabled {
		return "", nil
	}
	if cfg.StarRocksTLSCAFile == "" {
		return "true", nil
	}
	tlsConfig, err := starRocksTLSConfig(cfg)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256([]byte(cfg.Host + "\x00" + cfg.StarRocksTLSCAFile))
	name := "adapter_" + hex.EncodeToString(sum[:8])
	if _, loaded := registeredMySQLTLS.LoadOrStore(name, struct{}{}); !loaded {
		if err := mysql.RegisterTLSConfig(name, tlsConfig); err != nil {
			registeredMySQLTLS.Delete(name)
			return "", fmt.Errorf("register MySQL TLS config: %w", err)
		}
	}
	return name, nil
}
