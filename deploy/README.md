# Jaeger StarRocks Adapter - Deployment & Operations

## Quick Start (Direct Mode)

```bash
cd deploy
docker compose -f docker-compose-direct.yaml up -d
# Send OTLP to localhost:4317 or localhost:4318.
# Adapter remote storage: :17271; health: :14270; Jaeger UI: :16686.
```

## Quick Start (Kafka Mode)

```bash
cd deploy
docker compose -f docker-compose-kafka.yaml up -d
# Collector receives OTLP, exports to Kafka.
# Ingester consumes Kafka, writes to Adapter via OTLP.
# Send OTLP/gRPC to localhost:4317; Jaeger UI is available on :16686.
```

## Network Requirements

- Adapter -> FE HTTP (8030): Stream Load (307 redirect to BE/CN 8040).
- Adapter -> FE MySQL (9030): SQL queries + migrations.
- Adapter -> BE/CN HTTP (8040): Stream Load body (after 307 redirect).
- **All three must be reachable** in both shared-nothing and shared-data.
- Configure every permitted BE/CN hostname in
  `starrocks.stream_load_redirect_hosts`. Redirects to any other host or a
  different scheme are rejected before credentials are attached.

## TLS

- gRPC: configure `grpc.tls.cert_file` and `grpc.tls.key_file`; adding
  `grpc.tls.ca_file` requires verified client certificates (mTLS).
- StarRocks: set `starrocks.tls_enabled: true`; optionally set
  `starrocks.tls_ca_file`. Stream Load, probes, and MySQL all use TLS.
- Client-provided `x-tenant-id` is ignored by default. With mTLS, the verified
  client certificate Common Name is the tenant. Only set
  `tenant.trust_header: true` behind a gateway that strips and injects the
  header.

## Schema Migration

Migrations run automatically on startup and are tracked in `schema_versions`.
Set `starrocks.skip_migrate: true` (or
`ADAPTER_STARROCKS_SKIP_MIGRATE=true`) when migrations are managed separately.
The trace-index partition migration backfills a shadow table and atomically
swaps it into place.

## Rebuild Derived Data

```bash
# RebuildTags, RebuildCatalog, RebuildTraceIndex, AggregateDependencies
# are all idempotent INSERT...SELECT from jaeger_spans.
```

## TTL

```bash
# Run TTL to drop expired partitions (all 5 tables):
# The adapter runs maintenance every maintenance_interval_minutes.
# Dependency aggregation persists per-tenant watermarks and replays
# dependency_late_window_minutes for late spans. The same run drops partitions
# older than retention_days / derived_retention_days.
```

## Kafka Offset Semantics

- `message_marking.after: processed` = offset committed only after Adapter success.
- `retry_on_failure.max_elapsed_time: 0` = retry forever (no silent drop).
- Direct, Kafka-producer, and Kafka-consumer exporters use `file_storage`
  backed queues, so pending batches survive Collector container restarts.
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
4. Send an OTLP trace to `localhost:4317` or `localhost:4318`.
5. Query it at `http://localhost:16686`.
6. Run `go test ./test/contract/... -v` with `STARROCKS_HOST` set.

## Shared-Nothing vs Shared-Data

The Adapter uses the same config, DDL, and code in both modes. No topology-
specific properties in the schema. Switching modes does not change schema
versions. See `deploy/compatibility-matrix.md` for the full proof.
