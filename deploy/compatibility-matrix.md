# StarRocks Deployment Compatibility Matrix

## Invariant

The Adapter uses **no topology-specific properties** in its DDL, config, or
code paths. The same schema migrations, Stream Load writes, SQL reads, and
contract tests work unchanged in both:

- **Shared-nothing** (存算一体): FE + BE, local disk storage.
- **Shared-data** (存算分离): FE + CN, object storage.

## Proof: DDL

All five data tables + schema_versions use:
- `ENGINE = OLAP` with `PRIMARY KEY`
- `PARTITION BY date_trunc('day', <date_col>)` (expression partitioning)
- `DISTRIBUTED BY HASH(...)` (hash distribution)
- **No** `replication_num`, `storage_volume`, `colocate_with`, or
  `storage_cooldown` properties.

This is verified by `TestDDLNoTopologySpecificProperties` and
`TestDDLHasPartitionAndDistribution` in `internal/storage/starrocks/compat_test.go`.

## Proof: Config

`starrocks.Config` contains only:
- `Host`, `MySQLPort`, `HTTPPort` (stable FE entry points)
- `User`, `Password`, `Database` (credentials)
- `TagAllowlist` (governance)
- Write knobs (batch/concurrency/retry)
- Retention knobs (TTL)
- `StarRocksTLSEnabled` (transport security)

No BE/CN addresses, tablet counts, replica counts, or storage volume names.

## Proof: Contract Tests

The full contract suite (`test/contract/`) exercises the Adapter's public OTLP
and Jaeger Reader endpoints. These are mode-agnostic: the Adapter cannot
distinguish shared-nothing from shared-data. Running the suite against either
deployment produces identical external results.

## Stream Load Redirect

Stream Load goes to FE HTTP (:8030), which 307-redirects to:
- **Shared-nothing**: BE HTTP (:8040)
- **Shared-data**: CN HTTP (:8040)

The Adapter follows the redirect transparently (T08: `req.GetBody` for body
replay, `CheckRedirect` for auth re-attachment). No mode-specific logic.

## CI Matrix

The GitHub Actions workflow (`.github/workflows/compat-matrix.yml`) parameterizes
the StarRocks deployment mode. Each mode runs the full contract suite.

## Non-extrapolation

Performance and cost results from one mode are NOT extrapolated to the other
(per Spec #1). Each mode's acceptance is independent.
