package starrocks

import (
	"errors"
	"fmt"
	"strings"
)

const (
	DefaultMySQLPort = 9030
	DefaultHTTPPort  = 8030
	DefaultUser      = "root"
)

var (
	ErrConfigMissing = errors.New("starrocks config missing")
	ErrConfigInvalid = errors.New("starrocks config invalid")
)

type Config struct {
	Host         string   `mapstructure:"host"`
	MySQLPort    int      `mapstructure:"mysql_port"`
	HTTPPort     int      `mapstructure:"http_port"`
	User         string   `mapstructure:"user"`
	Password     string   `mapstructure:"password"`
	Database     string   `mapstructure:"database"`
	TagAllowlist []string `mapstructure:"tag_allowlist"`
	SkipMigrate  bool     `mapstructure:"skip_migrate"`

	// T08 batched Stream Load knobs. All optional; safe defaults are applied in
	// Validate. 0 or negative means "use default".
	WriteBatchMaxSpans    int `mapstructure:"write_batch_max_spans"`
	WriteBatchMaxBytes    int `mapstructure:"write_batch_max_bytes"`
	WriteFlushIntervalMS  int `mapstructure:"write_flush_interval_ms"`
	WriteMaxConcurrency   int `mapstructure:"write_max_concurrency"`
	WriteRequestTimeoutMS int `mapstructure:"write_request_timeout_ms"`
	WriteMaxAttempts      int `mapstructure:"write_max_attempts"`
	WriteBackoffBaseMS    int `mapstructure:"write_backoff_base_ms"`
	// T11 retention (days). 0 = default.
	RetentionDays               int `mapstructure:"retention_days"`
	DerivedRetentionDays        int `mapstructure:"derived_retention_days"`
	MaintenanceIntervalMinutes  int `mapstructure:"maintenance_interval_minutes"`
	DependencyLateWindowMinutes int `mapstructure:"dependency_late_window_minutes"`
	// T12 TLS: if enabled, Stream Load uses https:// and MySQL uses tls=true.
	StarRocksTLSEnabled bool   `mapstructure:"tls_enabled"`
	StarRocksTLSCAFile  string `mapstructure:"tls_ca_file"`

	// StreamLoadRedirectHosts is the explicit allowlist for FE redirects to
	// BE/CN hosts. The configured FE host is always allowed.
	StreamLoadRedirectHosts []string `mapstructure:"stream_load_redirect_hosts"`
	StreamLoadMaxRedirects  int      `mapstructure:"stream_load_max_redirects"`
}

func (c *Config) Validate(set bool) error {
	if !set {
		return ErrConfigMissing
	}

	c.applyDefaults()

	if strings.TrimSpace(c.Host) == "" {
		return fmt.Errorf("%w: host is required", ErrConfigInvalid)
	}
	if !validPort(c.MySQLPort) {
		return fmt.Errorf("%w: mysql_port must be between 1 and 65535", ErrConfigInvalid)
	}
	if !validPort(c.HTTPPort) {
		return fmt.Errorf("%w: http_port must be between 1 and 65535", ErrConfigInvalid)
	}
	if c.MySQLPort == c.HTTPPort {
		return fmt.Errorf("%w: mysql_port and http_port must differ", ErrConfigInvalid)
	}
	if strings.TrimSpace(c.User) == "" {
		return fmt.Errorf("%w: user is required", ErrConfigInvalid)
	}
	if c.Database != "" && !validIdentifier(c.Database) {
		return fmt.Errorf("%w: database must contain only letters, digits, and underscores", ErrConfigInvalid)
	}
	if c.StarRocksTLSCAFile != "" && !c.StarRocksTLSEnabled {
		return fmt.Errorf("%w: tls_ca_file requires tls_enabled", ErrConfigInvalid)
	}
	return nil
}

func (c *Config) applyDefaults() {
	if c.MySQLPort == 0 {
		c.MySQLPort = DefaultMySQLPort
	}
	if c.HTTPPort == 0 {
		c.HTTPPort = DefaultHTTPPort
	}
	if c.User == "" {
		c.User = DefaultUser
	}
	// T08 defaults.
	if c.WriteBatchMaxSpans <= 0 {
		c.WriteBatchMaxSpans = 1000
	}
	if c.WriteBatchMaxBytes <= 0 {
		c.WriteBatchMaxBytes = 8 * 1024 * 1024
	}
	if c.WriteFlushIntervalMS <= 0 {
		c.WriteFlushIntervalMS = 1000
	}
	if c.WriteMaxConcurrency <= 0 {
		c.WriteMaxConcurrency = 4
	}
	if c.WriteRequestTimeoutMS <= 0 {
		c.WriteRequestTimeoutMS = 30000
	}
	if c.WriteMaxAttempts <= 0 {
		c.WriteMaxAttempts = 4
	}
	if c.WriteBackoffBaseMS <= 0 {
		c.WriteBackoffBaseMS = 100
	}
	// T11 retention defaults.
	if c.RetentionDays <= 0 {
		c.RetentionDays = 7
	}
	if c.DerivedRetentionDays <= 0 {
		c.DerivedRetentionDays = 7
	}
	if c.MaintenanceIntervalMinutes <= 0 {
		c.MaintenanceIntervalMinutes = 60
	}
	if c.DependencyLateWindowMinutes <= 0 {
		c.DependencyLateWindowMinutes = 60
	}
	if c.StreamLoadMaxRedirects <= 0 {
		c.StreamLoadMaxRedirects = 5
	}
}

func validPort(port int) bool {
	return port >= 1 && port <= 65535
}

func validIdentifier(value string) bool {
	if value == "" || len(value) > 64 {
		return false
	}
	for _, r := range value {
		if r == '_' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' {
			continue
		}
		return false
	}
	return true
}
