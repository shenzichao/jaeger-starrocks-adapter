package starrocks_test

import (
	"context"
	"os"
	"strconv"
	"testing"

	"github.com/shenzichao/jaeger-starrocks-adapter/internal/storage/starrocks"
	"github.com/stretchr/testify/require"
)

// TestMigrateAgainstRealStarRocks applies the schema to a real StarRocks and
// asserts idempotent re-runs do not error or duplicate the version record.
func TestMigrateAgainstRealStarRocks(t *testing.T) {
	host := os.Getenv("STARROCKS_HOST")
	if host == "" {
		t.Skip("STARROCKS_HOST not set; skipping live migration test")
	}
	cfg := starrocks.Config{
		Host:      host,
		MySQLPort: envIntM("STARROCKS_MYSQL_PORT", starrocks.DefaultMySQLPort),
		HTTPPort:  envIntM("STARROCKS_HTTP_PORT", starrocks.DefaultHTTPPort),
		User:      envStrM("STARROCKS_USER", starrocks.DefaultUser),
		Password:  os.Getenv("STARROCKS_PASSWORD"),
		Database:  envStrM("STARROCKS_DATABASE", "jaeger"),
	}

	ctx := context.Background()
	db, err := starrocks.NewDB(ctx, cfg)
	require.NoError(t, err)
	defer db.Close()

	require.NoError(t, starrocks.Migrate(ctx, db), "first migration")
	require.NoError(t, starrocks.Migrate(ctx, db), "idempotent re-run")

	// Version 1 recorded exactly once.
	rows, err := db.QueryContext(ctx, "SELECT version FROM schema_versions WHERE version = 1")
	require.NoError(t, err)
	defer rows.Close()
	count := 0
	for rows.Next() {
		var v int64
		require.NoError(t, rows.Scan(&v))
		require.Equal(t, int64(1), v)
		count++
	}
	require.Equal(t, 1, count, "version 1 must be recorded exactly once")

	// All three tables exist.
	for _, table := range []string{"jaeger_spans", "jaeger_trace_index", "schema_versions"} {
		var name string
		err := db.QueryRowContext(ctx, "SHOW TABLES LIKE ?", table).Scan(&name)
		require.NoError(t, err, "expected table %s to exist", table)
		require.Equal(t, table, name)
	}
}

func envIntM(key string, fallback int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return fallback
}

func envStrM(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
