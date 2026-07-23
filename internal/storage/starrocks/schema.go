package starrocks

import (
	"context"
	"database/sql"
	"encoding/binary"
	"fmt"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
)

// DefaultTenant is the stable tenant used when no tenant is derived from the
// request context. Single-tenant deployments still carry it on every row and
// every query so the schema does not fork for multi-tenancy later.
const DefaultTenant = "default"

const defaultDatabase = "jaeger"

// ---------- Trace/Span ID encoding ----------
// Trace IDs are 16 bytes; stored as two signed int64 (hi, lo) in big-endian
// (fixed endianness) for lossless round-trip. Span IDs are 8 bytes -> int64.

func traceIDToHiLo(tid pcommon.TraceID) (hi int64, lo int64) {
	return int64(binary.BigEndian.Uint64(tid[:8])), int64(binary.BigEndian.Uint64(tid[8:]))
}

func hiLoToTraceID(hi, lo int64) pcommon.TraceID {
	var tid pcommon.TraceID
	binary.BigEndian.PutUint64(tid[:8], uint64(hi))
	binary.BigEndian.PutUint64(tid[8:], uint64(lo))
	return tid
}

func spanIDToInt64(sid pcommon.SpanID) int64 {
	return int64(binary.BigEndian.Uint64(sid[:]))
}

func int64ToSpanID(id int64) pcommon.SpanID {
	var sid pcommon.SpanID
	binary.BigEndian.PutUint64(sid[:], uint64(id))
	return sid
}

// ---------- DDL ----------
// No topology-specific properties (no replication_num, no storage_volume): the
// DDL works unchanged in both shared-nothing and shared-data deployments.

const schemaVersionsDDL = `
CREATE TABLE IF NOT EXISTS schema_versions (
  version              BIGINT NOT NULL,
  applied_at_unix_nano BIGINT NOT NULL
) ENGINE = OLAP
PRIMARY KEY (version)
DISTRIBUTED BY HASH(version) BUCKETS 1
`

const spansDDL = `
CREATE TABLE IF NOT EXISTS jaeger_spans (
  span_day             DATE     NOT NULL,
  tenant_id            VARCHAR(64) NOT NULL,
  trace_id_hi          BIGINT   NOT NULL,
  trace_id_lo          BIGINT   NOT NULL,
  span_id              BIGINT   NOT NULL,
  parent_span_id       BIGINT   NOT NULL,
  start_time_unix_nano BIGINT   NOT NULL,
  duration_nano        BIGINT   NOT NULL,
  service_name         VARCHAR(256) NOT NULL,
  operation_name       VARCHAR(256) NOT NULL,
  span_kind            INT      NOT NULL,
  status_code          INT      NOT NULL,
  status_message       VARCHAR(1024) NOT NULL,
  trace_state          VARCHAR(256) NOT NULL,
  flags                INT      NOT NULL,
  resource_attrs       JSON     NOT NULL,
  span_attrs           JSON     NOT NULL,
  events               JSON     NOT NULL,
  links                JSON     NOT NULL,
  scope_name           VARCHAR(256) NOT NULL,
  scope_version        VARCHAR(256) NOT NULL
) ENGINE = OLAP
PRIMARY KEY (span_day, tenant_id, trace_id_hi, trace_id_lo, span_id)
PARTITION BY date_trunc('day', span_day)
DISTRIBUTED BY HASH(tenant_id, trace_id_hi, trace_id_lo) BUCKETS 1
`

const traceIndexDDL = `
CREATE TABLE IF NOT EXISTS jaeger_trace_index (
  tenant_id            VARCHAR(64) NOT NULL,
  trace_id_hi          BIGINT   NOT NULL,
  trace_id_lo          BIGINT   NOT NULL,
  span_day             DATE     NOT NULL,
  start_time_unix_nano BIGINT   NOT NULL,
  end_time_unix_nano   BIGINT   NOT NULL,
  service_names        JSON     NOT NULL
) ENGINE = OLAP
PRIMARY KEY (tenant_id, trace_id_hi, trace_id_lo, span_day)
PARTITION BY date_trunc('day', span_day)
DISTRIBUTED BY HASH(tenant_id, trace_id_hi, trace_id_lo) BUCKETS 1
`

// jaegerTagsDDL is the EAV tag index used by governed tag search (T06). Only
// allowlisted keys are written here; span-level attributes remain authoritative
// on jaeger_spans. Typed value columns preserve tag type semantics (no string
// comparison of numeric/bool values). The primary key includes span_id so
// multi-tag AND semantics apply at the span (not trace) level. Hash
// distribution keeps a trace's tags collocated with its spans and index.
const jaegerTagsDDL = `
CREATE TABLE IF NOT EXISTS jaeger_tags (
  span_day     DATE         NOT NULL,
  tenant_id    VARCHAR(64)  NOT NULL,
  trace_id_hi  BIGINT       NOT NULL,
  trace_id_lo  BIGINT       NOT NULL,
  span_id      BIGINT       NOT NULL,
  tag_key      VARCHAR(256) NOT NULL,
  value_type   VARCHAR(16)  NOT NULL,
  value_string VARCHAR(4096) NOT NULL,
  value_int    BIGINT       NOT NULL,
  value_double DOUBLE       NOT NULL,
  value_bool   BOOLEAN      NOT NULL
) ENGINE = OLAP
PRIMARY KEY (span_day, tenant_id, trace_id_hi, trace_id_lo, span_id, tag_key)
PARTITION BY date_trunc('day', span_day)
DISTRIBUTED BY HASH(tenant_id, trace_id_hi, trace_id_lo) BUCKETS 1
`

// jaegerDepsDDL is the hourly dependency summary used by GetDependencies
// (T10). The aggregation job self-joins jaeger_spans on parent/child span
// relationships to derive cross-service edges. PK deduplicates re-runs.
const jaegerDepsDDL = `
CREATE TABLE IF NOT EXISTS jaeger_dependencies_hourly (
  hour_bucket    DATETIME     NOT NULL,
  tenant_id      VARCHAR(64)  NOT NULL,
  parent_service VARCHAR(256) NOT NULL,
  child_service  VARCHAR(256) NOT NULL,
  call_count     BIGINT       NOT NULL
) ENGINE = OLAP
PRIMARY KEY (hour_bucket, tenant_id, parent_service, child_service)
PARTITION BY date_trunc('day', hour_bucket)
DISTRIBUTED BY HASH(tenant_id, parent_service) BUCKETS 1
`

type migration struct {
	version int64
	stmts   []string
}

// jaegerServiceOpsDDL is the hour-bucketed service/operation catalog used by
// GetServices and GetOperations (T07). The primary key deduplicates writes,
// so a repeatedly-seen (service, operation, span_kind) collapses to one row per
// hour bucket. Distributed by tenant so per-tenant catalog reads stay local.
const jaegerServiceOpsDDL = `
CREATE TABLE IF NOT EXISTS jaeger_service_ops (
  hour_bucket    DATETIME     NOT NULL,
  tenant_id      VARCHAR(64)  NOT NULL,
  service_name   VARCHAR(256) NOT NULL,
  operation_name VARCHAR(256) NOT NULL,
  span_kind      INT          NOT NULL
) ENGINE = OLAP
PRIMARY KEY (hour_bucket, tenant_id, service_name, operation_name, span_kind)
PARTITION BY date_trunc('day', hour_bucket)
DISTRIBUTED BY HASH(tenant_id, service_name) BUCKETS 1
`

var migrations = []migration{
	{version: 1, stmts: []string{spansDDL, traceIndexDDL}},
	{version: 2, stmts: []string{jaegerTagsDDL}},
	{version: 3, stmts: []string{jaegerServiceOpsDDL}},
	{version: 4, stmts: []string{jaegerDepsDDL}},
	{version: 5, stmts: []string{"DROP TABLE IF EXISTS jaeger_trace_index", traceIndexDDL}},
}

// Migrate applies all pending schema versions idempotently. Re-running does not
// destroy existing data: tables use CREATE TABLE IF NOT EXISTS and each version
// is recorded in schema_versions, so applied versions are skipped.
func Migrate(ctx context.Context, db *sql.DB) error {
	if _, err := db.ExecContext(ctx, schemaVersionsDDL); err != nil {
		return fmt.Errorf("create schema_versions: %w", err)
	}
	for _, m := range migrations {
		applied, err := versionApplied(ctx, db, m.version)
		if err != nil {
			return err
		}
		if applied {
			continue
		}
		for _, stmt := range m.stmts {
			if _, err := db.ExecContext(ctx, stmt); err != nil {
				return fmt.Errorf("migration %d: %w", m.version, err)
			}
		}
		if _, err := db.ExecContext(ctx,
			"INSERT INTO schema_versions (version, applied_at_unix_nano) VALUES (?, ?)",
			m.version, time.Now().UnixNano()); err != nil {
			return fmt.Errorf("record migration %d: %w", m.version, err)
		}
	}
	return nil
}

func versionApplied(ctx context.Context, db *sql.DB, version int64) (bool, error) {
	var one int
	err := db.QueryRowContext(ctx,
		"SELECT 1 FROM schema_versions WHERE version = ?", version).Scan(&one)
	if err == sql.ErrNoRows {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("check migration %d: %w", version, err)
	}
	return true, nil
}

// NewDB opens a connection pool to the StarRocks FE MySQL port, creating the
// target database if it does not yet exist.
func NewDB(ctx context.Context, cfg Config) (*sql.DB, error) {
	dbName := cfg.Database
	if dbName == "" {
		dbName = defaultDatabase
	}

	admin, err := sql.Open("mysql", adminDSN(cfg))
	if err != nil {
		return nil, fmt.Errorf("open admin connection: %w", err)
	}
	defer admin.Close()
	if _, err := admin.ExecContext(ctx, fmt.Sprintf("CREATE DATABASE IF NOT EXISTS `%s`", dbName)); err != nil {
		return nil, fmt.Errorf("create database %s: %w", dbName, err)
	}

	db, err := sql.Open("mysql", dbDSN(cfg, dbName))
	if err != nil {
		return nil, fmt.Errorf("open db connection: %w", err)
	}
	return db, nil
}

func adminDSN(cfg Config) string {
	return fmt.Sprintf(
		"%s:%s@tcp(%s:%d)/?timeout=10s&readTimeout=60s&writeTimeout=30s&parseTime=true&interpolateParams=true",
		cfg.User, cfg.Password, cfg.Host, cfg.MySQLPort,
	)
}

func dbDSN(cfg Config, dbName string) string {
	return fmt.Sprintf(
		"%s:%s@tcp(%s:%d)/%s?timeout=10s&readTimeout=60s&writeTimeout=30s&parseTime=true&interpolateParams=true",
		cfg.User, cfg.Password, cfg.Host, cfg.MySQLPort, dbName,
	)
}
