package io.stargate.sgv2.jsonapi.api.v1.mcp;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Clock;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.logging.Level;
import org.jboss.logmanager.ExtLogRecord;
import org.junit.jupiter.api.Test;

class McpLoggingFilterTest {
  private static final Instant NOW = Instant.parse("2026-10-19T12:00:00Z");
  private static final String REQUEST_ID = "3480cda5-7ade-4f56-bc9f-d7d92407fb41";

  @Test
  void removesPayloadsFromMessagesParametersExceptionsAndContext() {
    var filter = new McpLoggingFilter(Optional.empty());
    var logRecord = sensitiveRecord("io.stargate.sgv2.jsonapi.service.processor.CommandProcessor");

    assertThat(filter.isLoggable(logRecord)).isTrue();
    assertThat(logRecord.getFormattedMessage())
        .contains("exception=java.lang.IllegalArgumentException")
        .doesNotContain("synthetic-");
    assertThat(logRecord.getParameters()).isNull();
    assertThat(logRecord.getThrown()).isNull();
    assertThat(logRecord.getMdcCopy())
        .containsExactlyInAnyOrderEntriesOf(
            Map.of(
                McpRequestLogging.REQUEST_ID,
                REQUEST_ID,
                McpLoggingFilter.EXCEPTION_TYPE,
                IllegalArgumentException.class.getName()));
    assertThat(logRecord.getNdc()).isEmpty();
    assertThat(logRecord.getMarker()).isNull();
    assertThat(logRecord.getLevel()).isEqualTo(Level.WARNING);
  }

  @Test
  void protectsFrameworkFailuresWithoutARequestContext() {
    var logRecord =
        sensitiveRecord("io.quarkiverse.mcp.server.http.runtime.StreamableHttpMcpMessageHandler");
    logRecord.setMdc(Map.of());
    assertThat(new McpLoggingFilter(Optional.empty()).isLoggable(logRecord)).isTrue();
    assertThat(logRecord.getFormattedMessage()).doesNotContain("synthetic-");
    assertThat(logRecord.getThrown()).isNull();
  }

  @Test
  void dropsRawTrafficEvenWhenDiagnosticsAreEnabled() {
    Clock clock = mock(Clock.class);
    when(clock.instant()).thenReturn(NOW);
    var filter = new McpLoggingFilter(Optional.of(NOW.plusSeconds(60).toString()), clock);
    assertThat(filter.isLoggable(sensitiveRecord("io.quarkus.mcp.server.traffic"))).isFalse();
  }

  @Test
  void preservesExceptionTypeAcrossMultipleHandlers() {
    Clock clock = mock(Clock.class);
    when(clock.instant()).thenReturn(NOW);
    for (var deadline :
        java.util.List.of(Optional.<String>empty(), Optional.of(NOW.plusSeconds(60).toString()))) {
      var logRecord = sensitiveRecord("io.stargate.command");
      var firstHandler = new McpLoggingFilter(deadline, clock);
      var secondHandler = new McpLoggingFilter(deadline, clock);

      assertThat(firstHandler.isLoggable(logRecord)).isTrue();
      assertThat(secondHandler.isLoggable(logRecord)).isTrue();
      assertThat(logRecord.getFormattedMessage())
          .contains("exception=java.lang.IllegalArgumentException")
          .doesNotContain("synthetic-");
    }
  }

  @Test
  void diagnosticsKeepOnlyBoundedStackLocationsAndExpire() {
    Clock clock = mock(Clock.class);
    when(clock.instant()).thenReturn(NOW);
    var filter = new McpLoggingFilter(Optional.of(NOW.plusSeconds(60).toString()), clock);
    var logRecord = sensitiveRecord("io.stargate.command");
    StackTraceElement frame = new StackTraceElement("example.Command", "run", "Command.java", 42);
    logRecord
        .getThrown()
        .setStackTrace(java.util.Collections.nCopies(40, frame).toArray(StackTraceElement[]::new));

    assertThat(filter.isLoggable(logRecord)).isTrue();
    assertThat(logRecord.getThrown().getMessage()).doesNotContain("synthetic-");
    assertThat(logRecord.getThrown().getCause()).isNull();
    assertThat(logRecord.getThrown().getSuppressed()).isEmpty();
    assertThat(logRecord.getThrown().getStackTrace()).hasSize(32).containsOnly(frame);

    when(clock.instant()).thenReturn(NOW.plusSeconds(60));
    var expired = sensitiveRecord("io.stargate.command");
    assertThat(filter.isLoggable(expired)).isTrue();
    assertThat(expired.getThrown()).isNull();
  }

  @Test
  void rejectsUnboundedOrMalformedDiagnosticConfigurationWithoutEchoingIt() {
    Clock clock = mock(Clock.class);
    when(clock.instant()).thenReturn(NOW);
    assertThatIllegalArgumentException()
        .isThrownBy(() -> new McpLoggingFilter(Optional.of(NOW.plusSeconds(901).toString()), clock))
        .withMessageContaining("at most 15 minutes");
    assertThatIllegalArgumentException()
        .isThrownBy(() -> new McpLoggingFilter(Optional.of("synthetic-config-secret"), clock))
        .withMessage("MCP diagnostics-until must be an ISO-8601 timestamp")
        .withNoCause();
  }

  @Test
  void leavesOrdinaryHttpAndBillingRecordsUnchanged() {
    var filter = new McpLoggingFilter(Optional.empty());
    var http = sensitiveRecord("io.stargate.http");
    http.setMdc(Map.of());
    var billing = sensitiveRecord("billing.events");
    for (var logRecord : java.util.List.of(http, billing)) {
      String message = logRecord.getMessage();
      Throwable failure = logRecord.getThrown();
      assertThat(filter.isLoggable(logRecord)).isTrue();
      assertThat(logRecord.getMessage()).isEqualTo(message);
      assertThat(logRecord.getThrown()).isSameAs(failure);
    }
  }

  private ExtLogRecord sensitiveRecord(String logger) {
    var logRecord =
        new ExtLogRecord(Level.WARNING, "synthetic-message-secret %s", getClass().getName());
    logRecord.setLoggerName(logger);
    logRecord.setParameters(new Object[] {Map.of("access_token", "synthetic-parameter-secret")});
    var failure =
        new IllegalArgumentException(
            "synthetic-exception-secret", new RuntimeException("synthetic-cause-secret"));
    failure.addSuppressed(new IllegalStateException("synthetic-suppressed-secret"));
    logRecord.setThrown(failure);
    logRecord.setMdc(
        Map.of(McpRequestLogging.REQUEST_ID, REQUEST_ID, "tenantId", "synthetic-tenant-secret"));
    logRecord.setNdc("synthetic-ndc-secret");
    logRecord.setMarker("synthetic-marker-secret");
    return logRecord;
  }
}
