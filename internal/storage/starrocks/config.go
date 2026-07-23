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
}

func validPort(port int) bool {
	return port >= 1 && port <= 65535
}
