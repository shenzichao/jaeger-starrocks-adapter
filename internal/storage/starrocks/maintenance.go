package starrocks

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// MaintenanceResult is the observable outcome of one scheduled lifecycle run.
type MaintenanceResult struct {
	DependencyStart time.Time
	DependencyEnd   time.Time
	TTL             TTLResult
	Errors          []string
}

// RunMaintenance catches dependency aggregation up from the persisted
// watermark, replays a configurable late-arrival window, and applies TTL.
// Both operations are idempotent and can safely be retried.
func RunMaintenance(ctx context.Context, db *sql.DB, cfg Config, now time.Time) MaintenanceResult {
	cfg.applyDefaults()
	result := MaintenanceResult{}
	if db == nil {
		result.Errors = append(result.Errors, "database unavailable")
		return result
	}
	now = now.UTC()
	end := now.Truncate(time.Hour)
	lateWindow := time.Duration(cfg.DependencyLateWindowMinutes) * time.Minute
	retentionStart := end.AddDate(0, 0, -cfg.DerivedRetentionDays)
	result.DependencyEnd = end
	tenants, err := listTenants(ctx, db)
	if err != nil {
		result.Errors = append(result.Errors, fmt.Sprintf("list tenants: %v", err))
	}
	for _, tenant := range tenants {
		job := "dependencies:" + tenant
		// A tenant's first run backfills every span that can still be retained.
		// Later runs resume from the durable watermark and replay the configured
		// late-arrival window, capped at the retention boundary.
		start := retentionStart
		if watermark, err := readWatermark(ctx, db, job); err == nil {
			start = watermark.Add(-lateWindow)
			if start.Before(retentionStart) {
				start = retentionStart
			}
		} else if !errors.Is(err, sql.ErrNoRows) {
			result.Errors = append(result.Errors, fmt.Sprintf("read dependency watermark for %s: %v", tenant, err))
		}
		if result.DependencyStart.IsZero() || start.Before(result.DependencyStart) {
			result.DependencyStart = start
		}
		if !start.Before(end) {
			continue
		}
		if err := AggregateDependencies(ctx, db, tenant, start.UnixNano(), end.UnixNano()); err != nil {
			result.Errors = append(result.Errors, fmt.Sprintf("aggregate dependencies for %s: %v", tenant, err))
		} else if err := writeWatermark(ctx, db, job, end); err != nil {
			result.Errors = append(result.Errors, fmt.Sprintf("write dependency watermark for %s: %v", tenant, err))
		}
	}
	result.TTL = RunTTL(ctx, db, cfg)
	result.Errors = append(result.Errors, result.TTL.Errors...)
	return result
}

func listTenants(ctx context.Context, db *sql.DB) ([]string, error) {
	rows, err := db.QueryContext(ctx, "SELECT DISTINCT tenant_id FROM jaeger_spans")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var tenants []string
	for rows.Next() {
		var tenant string
		if err := rows.Scan(&tenant); err != nil {
			return nil, err
		}
		tenants = append(tenants, tenant)
	}
	return tenants, rows.Err()
}

func readWatermark(ctx context.Context, db *sql.DB, job string) (time.Time, error) {
	var value int64
	if err := db.QueryRowContext(ctx,
		"SELECT watermark_unix_nano FROM maintenance_watermarks WHERE job_name = ?", job).Scan(&value); err != nil {
		return time.Time{}, err
	}
	return time.Unix(0, value).UTC(), nil
}

func writeWatermark(ctx context.Context, db *sql.DB, job string, watermark time.Time) error {
	_, err := db.ExecContext(ctx, `
INSERT INTO maintenance_watermarks (job_name, watermark_unix_nano, updated_at_unix_nano)
VALUES (?, ?, ?)`, job, watermark.UnixNano(), time.Now().UTC().UnixNano())
	return err
}

func (s *Store) RunMaintenance(ctx context.Context, now time.Time) MaintenanceResult {
	return RunMaintenance(ctx, s.db, s.config, now)
}
