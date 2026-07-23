# Jaeger StarRocks Adapter - Deployment & Operations

## Quick Start (Direct Mode)

```bash
cd deploy
docker compose -f docker-compose-direct.yaml up -d
# Adapter is on :17271 (gRPC OTLP) and :14270 (HTTP health).
# Send OTLP traces to :17271. Query via Jaeger UI pointed at the adapter.
```

## Quick Start (Kafka Mode)

```bash
cd deploy
docker compose -f docker-compose-kafka.yaml up -d
# Collector receives OTLP on :4317, exports to Kafka.
# Ingester consumes Kafka, writes to Adapter via OTLP.
# Query results are identical to direct mode.
```

## Network Requirements

- Adapter -> FE HTTP (8030): Stream Load (307 redirect to BE/CN 8040).
- Adapter -> FE MySQL (9030): SQL queries + migrations.
- Adapter -> BE/CN HTTP (8040): Stream Load body (after 307 redirect).
- **All three must be reachable** in both shared-nothing and shared-data.

## TLS

- gRPC: set `GRPCTLSCertFile` / `GRPCTLSKeyFile` (optional `GRPCTLSCAFile` for mTLS).
- StarRocks: set `StarRocksTLSEnabled: true` (uses https:// + MySQL tls=true).

## Schema Migration

Migrations run automatically on startup (idempotent). To disable auto-migration,
set `ADAPTER_SKIP_MIGRATE=true` (future; currently always runs). Versions are
tracked in `schema_versions`. Re-running is safe (CREATE IF NOT EXISTS + version
check).

## Rebuild Derived Data

```bash
# Rebuild trace index for a tenant + time range:
# (via the Adapter's SQL interface or a maintenance script)
# RebuildTags, RebuildCatalog, RebuildTraceIndex, AggregateDependencies
# are all idempotent INSERT...SELECT from jaeger_spans.
```

## TTL

```bash
# Run TTL to drop expired partitions (all 5 tables):
# RunTTL(ctx, db, cfg) drops partitions older than RetentionDays /
# DerivedRetentionDays. Call periodically (e.g., daily cron).
```

## Kafka Offset Semantics

- `message_marking.after: processed` = offset committed only after Adapter success.
- `retry_on_failure.max_elapsed_time: 0` = retry forever (no silent drop).
- At-least-once delivery is safe (PK upsert = idempotent).

## Permanent Failure Handling

- Invalid spans (zero trace/span ID) -> `codes.InvalidArgument` (no retry).
- Route permanently failed Kafka messages to a DLQ for manual inspection.

## Health Checks

- `GET /healthz/live` - process alive.
- `GET /healthz/ready/config` - config valid.
- `GET /healthz/ready/downstream` - StarRocks FE reachable (HTTP + MySQL).
- `GET /healthz/status` - aggregate.

## Smoke Test

1. Start the adapter (`docker compose up`).
2. `curl http://localhost:14270/healthz/live` -> 200.
3. `curl http://localhost:14270/healthz/ready/downstream` -> 200 (when StarRocks ready).
4. Send an OTLP trace via `otelcol` or a test client to :17271.
5. Query via Jaeger UI or `GetTrace` RPC -> trace returned.
6. Run `go test ./test/contract/... -v` with `STARROCKS_HOST` set.

## Shared-Nothing vs Shared-Data

The Adapter uses the same config, DDL, and code in both modes. No topology-
specific properties in the schema. Switching modes does not change schema
versions. See `deploy/compatibility-matrix.md` for the full proof.
