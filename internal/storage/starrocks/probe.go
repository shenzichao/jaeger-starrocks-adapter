package starrocks

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql" // registers the mysql driver; also provides MySQLError typing
)

type HTTPStatus string

const (
	HTTPUp       HTTPStatus = "up"
	HTTPDraining HTTPStatus = "draining"
	HTTPDown     HTTPStatus = "down"
)

type MySQLStatus string

const (
	MySQLReady       MySQLStatus = "ready"
	MySQLUnreachable MySQLStatus = "unreachable"
	MySQLAuthFailed  MySQLStatus = "auth_failed"
	MySQLNotReady    MySQLStatus = "not_ready"
	MySQLNotChecked  MySQLStatus = "not_checked"
)

type Result struct {
	Ready bool
	HTTP  HTTPStatus
	MySQL MySQLStatus
}

type SQLCheck func(ctx context.Context) error

type Probe struct {
	config   Config
	sqlCheck SQLCheck
	client   *http.Client
	db       *sql.DB
}

type Option func(*Probe)

func WithSQLCheck(check SQLCheck) Option {
	return func(p *Probe) { p.sqlCheck = check }
}

func NewProbe(config Config, opts ...Option) *Probe {
	p := &Probe{
		config: config,
		client: &http.Client{Timeout: 3 * time.Second},
	}
	// The default SQL check reuses one long-lived connection pool rather than
	// opening a *sql.DB on every probe tick.
	if db, err := sql.Open("mysql", dsn(config)); err == nil {
		p.db = db
		p.sqlCheck = p.defaultSQLCheck
	} else {
		p.sqlCheck = func(context.Context) error { return err }
	}
	for _, opt := range opts {
		opt(p)
	}
	return p
}

// Close releases the long-lived MySQL connection pool used by the default SQL
// check. It is a no-op when a custom SQLCheck was injected.
func (p *Probe) Close() {
	if p.db != nil {
		_ = p.db.Close()
	}
}

func (p *Probe) Check(ctx context.Context) Result {
	result := Result{HTTP: HTTPDown, MySQL: MySQLNotChecked}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.healthURL(), nil)
	if err != nil {
		return result
	}

	resp, err := p.client.Do(req)
	if err != nil {
		return result
	}
	defer resp.Body.Close()

	switch resp.StatusCode {
	case http.StatusOK:
		result.HTTP = HTTPUp
	case http.StatusInternalServerError:
		result.HTTP = HTTPDraining
		return result
	default:
		// Any other response means the FE is not serving a healthy /api/health;
		// treat it as down (conservative: never report ready on an unexpected status).
		result.HTTP = HTTPDown
		return result
	}

	result.MySQL = classifySQLError(p.sqlCheck(ctx))
	result.Ready = result.MySQL == MySQLReady
	return result
}

func (p *Probe) healthURL() string {
	return fmt.Sprintf("http://%s:%d/api/health", p.config.Host, p.config.HTTPPort)
}

func (p *Probe) defaultSQLCheck(ctx context.Context) error {
	var one int
	// Plain QueryRowContext avoids prepared statements, which StarRocks does not
	// support reliably over the MySQL protocol (see StarRocks issue #52688).
	return p.db.QueryRowContext(ctx, "SELECT 1").Scan(&one)
}

func dsn(config Config) string {
	return fmt.Sprintf(
		"%s:%s@tcp(%s:%d)/?timeout=3s&readTimeout=10s&parseTime=true&interpolateParams=true",
		config.User, config.Password, config.Host, config.MySQLPort,
	)
}

func classifySQLError(err error) MySQLStatus {
	if err == nil {
		return MySQLReady
	}

	var mysqlErr *mysql.MySQLError
	if errors.As(err, &mysqlErr) && mysqlErr.Number == 1045 {
		return MySQLAuthFailed
	}

	var netOp *net.OpError
	if errors.As(err, &netOp) {
		return MySQLUnreachable
	}

	// String matching is intentionally conservative: StarRocks' "not yet elected
	// leader" message is not a typed error, so we sniff for it. Anything
	// unrecognized (including context.DeadlineExceeded) falls through to
	// MySQLUnreachable, the safe "not ready" classification.
	lower := strings.ToLower(err.Error())
	if strings.Contains(lower, "ready") || strings.Contains(lower, "globalstatemgr") {
		return MySQLNotReady
	}

	return MySQLUnreachable
}
