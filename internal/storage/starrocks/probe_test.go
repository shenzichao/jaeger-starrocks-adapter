package starrocks_test

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"testing"

	"github.com/go-sql-driver/mysql"
	"github.com/shenzichao/jaeger-starrocks-adapter/internal/storage/starrocks"
	"github.com/stretchr/testify/require"
)

func TestProbeCheck(t *testing.T) {
	tests := []struct {
		name          string
		httpStatus    int
		sqlError      error
		wantReady     bool
		wantHTTP      starrocks.HTTPStatus
		wantMySQL     starrocks.MySQLStatus
		wantSQLCalled bool
	}{
		{
			name:          "ready when FE health and query succeed",
			httpStatus:    http.StatusOK,
			wantReady:     true,
			wantHTTP:      starrocks.HTTPUp,
			wantMySQL:     starrocks.MySQLReady,
			wantSQLCalled: true,
		},
		{
			name:       "draining FE does not query mysql",
			httpStatus: http.StatusInternalServerError,
			wantHTTP:   starrocks.HTTPDraining,
			wantMySQL:  starrocks.MySQLNotChecked,
		},
		{
			name:          "authentication failure is distinct",
			httpStatus:    http.StatusOK,
			sqlError:      &mysql.MySQLError{Number: 1045, Message: "access denied"},
			wantHTTP:      starrocks.HTTPUp,
			wantMySQL:     starrocks.MySQLAuthFailed,
			wantSQLCalled: true,
		},
		{
			name:          "FE initialization is not ready",
			httpStatus:    http.StatusOK,
			sqlError:      errors.New("wait globalStateMgr to be ready"),
			wantHTTP:      starrocks.HTTPUp,
			wantMySQL:     starrocks.MySQLNotReady,
			wantSQLCalled: true,
		},
		{
			name:       "unreachable FE HTTP is distinct",
			httpStatus: 0,
			wantHTTP:   starrocks.HTTPDown,
			wantMySQL:  starrocks.MySQLNotChecked,
		},
		{
			name:       "unexpected status is down not draining",
			httpStatus: http.StatusServiceUnavailable,
			wantHTTP:   starrocks.HTTPDown,
			wantMySQL:  starrocks.MySQLNotChecked,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			config, closeServer := probeTestConfig(t, tt.httpStatus)
			defer closeServer()

			sqlCalled := false
			probe := starrocks.NewProbe(config, starrocks.WithSQLCheck(func(context.Context) error {
				sqlCalled = true
				return tt.sqlError
			}))

			got := probe.Check(context.Background())
			require.Equal(t, tt.wantReady, got.Ready)
			require.Equal(t, tt.wantHTTP, got.HTTP)
			require.Equal(t, tt.wantMySQL, got.MySQL)
			require.Equal(t, tt.wantSQLCalled, sqlCalled)
		})
	}
}

func TestProbeClassifiesNetworkQueryFailure(t *testing.T) {
	config, closeServer := probeTestConfig(t, http.StatusOK)
	defer closeServer()

	probe := starrocks.NewProbe(config, starrocks.WithSQLCheck(func(context.Context) error {
		return &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}
	}))

	got := probe.Check(context.Background())
	require.False(t, got.Ready)
	require.Equal(t, starrocks.MySQLUnreachable, got.MySQL)
}

func probeTestConfig(t *testing.T, status int) (starrocks.Config, func()) {
	t.Helper()
	if status == 0 {
		return starrocks.Config{Host: "127.0.0.1", HTTPPort: 1, MySQLPort: 9030, User: "root"}, func() {}
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "/api/health", r.URL.Path)
		w.WriteHeader(status)
	}))
	parsed, err := url.Parse(server.URL)
	require.NoError(t, err)
	host, portText, err := net.SplitHostPort(parsed.Host)
	require.NoError(t, err)
	port, err := strconv.Atoi(portText)
	require.NoError(t, err)

	return starrocks.Config{Host: host, HTTPPort: port, MySQLPort: 9030, User: "root"}, server.Close
}
