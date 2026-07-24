package starrocks

import (
	"net"
	"strconv"
	"time"

	"github.com/go-sql-driver/mysql"
)

func formatMySQLDSN(
	cfg Config,
	database string,
	tlsParameter string,
	connectTimeout time.Duration,
	readTimeout time.Duration,
	writeTimeout time.Duration,
) string {
	dsn := mysql.NewConfig()
	dsn.User = cfg.User
	dsn.Passwd = cfg.Password
	dsn.Net = "tcp"
	dsn.Addr = net.JoinHostPort(cfg.Host, strconv.Itoa(cfg.MySQLPort))
	dsn.DBName = database
	dsn.Timeout = connectTimeout
	dsn.ReadTimeout = readTimeout
	dsn.WriteTimeout = writeTimeout
	dsn.ParseTime = true
	dsn.InterpolateParams = true
	dsn.TLSConfig = tlsParameter
	return dsn.FormatDSN()
}
