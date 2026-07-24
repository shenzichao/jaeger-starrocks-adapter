package io.jaeger.smoke;

import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Scope;
import io.opentelemetry.exporter.otlp.trace.OtlpGrpcSpanExporter;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.resources.Resource;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import redis.clients.jedis.Jedis;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.UUID;

/** Sends one parent trace containing MySQL and Redis client spans to a local OTLP collector. */
public final class OtelMysqlRedisSmoke {
  private static final String MYSQL_URL = env("MYSQL_URL", "jdbc:mysql://localhost:13306/pricing?useSSL=false&allowPublicKeyRetrieval=true");
  private static final String MYSQL_USER = env("MYSQL_USER", "root");
  private static final String MYSQL_PASSWORD = env("MYSQL_PASSWORD", "123456");
  private static final String REDIS_HOST = env("REDIS_HOST", "localhost");
  private static final int REDIS_PORT = Integer.parseInt(env("REDIS_PORT", "16379"));
  private static final String OTLP_ENDPOINT = env("OTEL_EXPORTER_OTLP_ENDPOINT", "http://localhost:4317");

  private OtelMysqlRedisSmoke() {}

  public static void main(String[] args) throws Exception {
    OtlpGrpcSpanExporter exporter = OtlpGrpcSpanExporter.builder()
        .setEndpoint(OTLP_ENDPOINT)
        .setTimeout(Duration.ofSeconds(10))
        .build();
    SdkTracerProvider provider = SdkTracerProvider.builder()
        .setResource(Resource.getDefault().merge(Resource.create(Attributes.builder()
            .put("service.name", "java-mysql-redis-smoke")
            .put("service.version", "1.0.0")
            .build())))
        .addSpanProcessor(SimpleSpanProcessor.create(exporter))
        .build();
    OpenTelemetry openTelemetry = OpenTelemetrySdk.builder().setTracerProvider(provider).build();
    Tracer tracer = openTelemetry.getTracer("io.jaeger.smoke", "1.0.0");

    Span workflow = tracer.spanBuilder("smoke-test.workflow").startSpan();
    try (Scope ignored = workflow.makeCurrent()) {
      String value = "smoke-" + UUID.randomUUID();
      exerciseMySql(tracer, value);
      exerciseRedis(tracer, value);
      workflow.setStatus(StatusCode.OK);
      System.out.println("SMOKE_TEST_OK value=" + value);
    } catch (Exception e) {
      workflow.recordException(e);
      workflow.setStatus(StatusCode.ERROR, e.getMessage());
      throw e;
    } finally {
      workflow.end();
      provider.shutdown().join(15, java.util.concurrent.TimeUnit.SECONDS);
    }
  }

  private static void exerciseMySql(Tracer tracer, String value) throws Exception {
    Span span = tracer.spanBuilder("mysql.insert-and-select")
        .setAttribute("db.system", "mysql")
        .setAttribute("server.address", "localhost")
        .setAttribute("server.port", 13306)
        .startSpan();
    try (Scope ignored = span.makeCurrent();
         Connection connection = DriverManager.getConnection(MYSQL_URL, MYSQL_USER, MYSQL_PASSWORD);
         Statement statement = connection.createStatement()) {
      statement.execute("CREATE TABLE IF NOT EXISTS otel_java_smoke_records (id VARCHAR(64) PRIMARY KEY, value VARCHAR(128) NOT NULL)");
      try (PreparedStatement insert = connection.prepareStatement(
          "INSERT INTO otel_java_smoke_records (id, value) VALUES (?, ?)")) {
        insert.setString(1, value);
        insert.setString(2, value);
        insert.executeUpdate();
      }
      try (PreparedStatement select = connection.prepareStatement(
          "SELECT value FROM otel_java_smoke_records WHERE id = ?")) {
        select.setString(1, value);
        try (ResultSet result = select.executeQuery()) {
          if (!result.next() || !value.equals(result.getString(1))) {
            throw new IllegalStateException("MySQL round trip returned an unexpected value");
          }
        }
      }
      span.setStatus(StatusCode.OK);
    } catch (Exception e) {
      span.recordException(e);
      span.setStatus(StatusCode.ERROR, e.getMessage());
      throw e;
    } finally {
      span.end();
    }
  }

  private static void exerciseRedis(Tracer tracer, String value) {
    Span span = tracer.spanBuilder("redis.set-and-get")
        .setAttribute("db.system", "redis")
        .setAttribute("server.address", REDIS_HOST)
        .setAttribute("server.port", REDIS_PORT)
        .startSpan();
    try (Scope ignored = span.makeCurrent(); Jedis redis = new Jedis(REDIS_HOST, REDIS_PORT)) {
      String key = "otel:java-smoke:" + value;
      redis.setex(key, 300, value);
      if (!value.equals(redis.get(key))) {
        throw new IllegalStateException("Redis round trip returned an unexpected value");
      }
      span.setStatus(StatusCode.OK);
    } catch (Exception e) {
      span.recordException(e);
      span.setStatus(StatusCode.ERROR, e.getMessage());
      throw e;
    } finally {
      span.end();
    }
  }

  private static String env(String name, String fallback) {
    String value = System.getenv(name);
    return value == null || value.trim().isEmpty() ? fallback : value;
  }
}
