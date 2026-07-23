# Kafka Intake Path

The Adapter itself is **Kafka-unaware** - it receives OTLP `TraceService/Export`
calls regardless of whether traces arrive directly or via Kafka.

## Architecture

```
Collector (OTLP recv) -> Kafka Exporter (otlp_proto) -> Kafka Topic
                                                           |
                                                           v
Ingester (Kafka recv, otlp_proto) -> OTLP Export -> Adapter -> StarRocks
```

## Files

- `collector-kafka.yaml` - Collector with OTLP receiver + Kafka exporter.
- `ingester-kafka.yaml` - Ingester with Kafka receiver (`message_marking.after:
  processed` = offset committed only after Adapter success) + OTLP exporter.

## Offset semantics

`message_marking.after: processed` means the consumer offset is committed
**only after** the OTLP Export to the Adapter returns success. If the Adapter
or StarRocks is down, the offset does not advance past unprocessed data.

At-least-once delivery is safe because the Adapter uses deterministic PK
upsert (T03): re-delivering the same span is idempotent.

## Permanent failure handling

The OTLP Exporter's `retry_on_failure` with `max_elapsed_time: 0` retries
indefinitely. The operator must intervene (e.g., deploy a DLQ via a secondary
Kafka topic for permanently-failed messages). The Adapter rejects invalid
spans with `codes.InvalidArgument` (T03).

## Equivalence with direct mode

The Adapter sees the same OTLP `ExportTraceServiceRequest` regardless of path.
Storage and read semantics are identical. The contract test suite
(`test/contract/`) exercises the same OTLP endpoint and covers both paths.
