# Performance Baseline Methodology

## Load Model

| Parameter | Value (test) | Value (production - deployer fills) |
|---|---|---|
| Traces | 1000 | TBD |
| Spans/trace (avg) | 5 | TBD |
| Spans/trace (extreme) | 100 | TBD |
| Services | 10 | TBD |
| Tag cardinality | 5 keys, 10 vals each | TBD |
| Retention | 7 days | TBD |
| Out-of-order ratio | 5% | TBD |
| Hardware | dev laptop | TBD |

## Metrics

| Metric | Method | Threshold (test) |
|---|---|---|
| Write throughput (spans/s) | Write N spans, measure elapsed | > 50 |
| GetTrace P99 | Write 1 trace, GetTrace x100, p99 | < 500ms |
| FindTraces P99 | FindTraceIDs x10, p99 | < 2s |
| GetServices latency | GetServices x10 | < 500ms |
| GetDependencies latency | After aggregation, GetDependencies x10 | < 500ms |

## Batch Parameters (record for reproducibility)

- WriteBatchMaxSpans, WriteBatchMaxBytes, WriteFlushIntervalMS
- WriteMaxConcurrency, WriteMaxAttempts, WriteBackoffBaseMS
- MaintenanceIntervalMinutes, DependencyLateWindowMinutes
- Stream Load compaction/version metrics (from StarRocks BE/CN)

## Query Plan Verification

- GetTrace: EXPLAIN shows `span_day IN (...)` partition pruning + hash distribution on (tenant, trace_id).
- FindTraces: EXPLAIN shows GROUP BY trace_id with no full-table scan when filters are present.
- Tag search: EXPLAIN shows INNER JOIN on jaeger_tags with span_id (no cross-span stitching).

## Failure Recovery

- Adapter pause: Kafka backlog grows, offset does not advance, recovery drains.
- StarRocks pause: Stream Load retries (T08), offset does not advance, recovery drains.
- Measure: backlog growth rate, recovery throughput, time-to-consistency.

## Mode Independence

Results are recorded per StarRocks mode (shared-nothing / shared-data) but NOT
compared or extrapolated across modes (per Spec #1).
