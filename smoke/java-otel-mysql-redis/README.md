# Java + MySQL + Redis OTLP smoke test

This program exercises the local Docker MySQL (`localhost:13306`) and Redis
(`localhost:16379`) services, creates a parent trace plus one span for each
datastore, and exports them to a local OTLP/gRPC endpoint (`localhost:4317`).

```bash
export JAVA_HOME=/Library/Java/JavaVirtualMachines/jdk1.8.0_482.jdk/Contents/Home
mvn -q exec:java
```

The endpoint and datastore connection settings can be overridden with
`OTEL_EXPORTER_OTLP_ENDPOINT`, `MYSQL_URL`, `MYSQL_USER`, `MYSQL_PASSWORD`,
`REDIS_HOST`, and `REDIS_PORT`.
