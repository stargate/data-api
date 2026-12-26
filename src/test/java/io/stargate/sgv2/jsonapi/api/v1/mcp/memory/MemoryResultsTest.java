package io.stargate.sgv2.jsonapi.api.v1.mcp.memory;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.uuid.Generators;
import io.quarkiverse.mcp.server.ToolResponse;
import io.stargate.sgv2.jsonapi.api.model.command.CommandResult;
import io.stargate.sgv2.jsonapi.api.model.command.ResponseData;
import io.stargate.sgv2.jsonapi.api.model.command.tracing.RequestTracing;
import io.stargate.sgv2.jsonapi.exception.SchemaException;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class MemoryResultsTest {
  private static final ObjectMapper MAPPER = new ObjectMapper();

  private static String newId() {
    return Generators.timeBasedEpochGenerator().generate().toString();
  }

  private static CommandResult resultWithRows(String... rowsJson) throws Exception {
    var docs = new java.util.ArrayList<JsonNode>();
    for (String row : rowsJson) {
      docs.add(MAPPER.readTree(row));
    }
    return new CommandResult(new ResponseData.MultiResponseData(docs, null), null, null);
  }

  private static String row(String id, String extra) {
    return "{\"memory_id\":\""
        + id
        + "\",\"namespace\":\"n\",\"content\":\"c\",\"metadata\":{\"k\":\"v\"},"
        + "\"created_at\":\"2026-01-01T00:00:00Z\",\"updated_at\":\"2026-01-02T00:00:00Z\""
        + extra
        + "}";
  }

  @Test
  void recordsMapSimilarityToScore() throws Exception {
    String id = newId();
    var records = MemoryResults.records(resultWithRows(row(id, ",\"$similarity\":0.9")));

    assertThat(records).hasSize(1);
    MemoryRecord r = records.get(0);
    assertThat(r.memoryId()).isEqualTo(id);
    assertThat(r.namespace()).isEqualTo("n");
    assertThat(r.content()).isEqualTo("c");
    assertThat(r.metadata()).isEqualTo(Map.of("k", "v"));
    assertThat(r.score()).isEqualTo(0.9);
    assertThat(r.createdAt()).isEqualTo("2026-01-01T00:00:00Z");
    assertThat(r.updatedAt()).isEqualTo("2026-01-02T00:00:00Z");
  }

  @Test
  void listRecordsHaveNoScore() throws Exception {
    var records = MemoryResults.records(resultWithRows(row(newId(), "")));
    assertThat(records.get(0).score()).isNull();

    ToolResponse response = MemoryResults.success(Map.of("memories", records));
    assertThat(response.content().get(0).asText().text()).doesNotContain("\"score\"");
    assertThat(MAPPER.writeValueAsString(response.structuredContent())).doesNotContain("\"score\"");
    assertThat(response.content().get(0).asText().text()).contains("\"memory_id\"");
  }

  @Test
  void successTextEqualsStructuredContent() throws Exception {
    var records = MemoryResults.records(resultWithRows(row(newId(), ",\"$similarity\":0.5")));
    ToolResponse response = MemoryResults.success(Map.of("memories", records, "count", 1));

    assertThat(response.isError()).isFalse();
    assertThat(response.content()).hasSize(1);
    JsonNode text = MAPPER.readTree(response.content().get(0).asText().text());
    JsonNode structured = MAPPER.valueToTree(response.structuredContent());
    assertThat(text).isEqualTo(structured);
    assertThat(text.at("/memories/0/score").asDouble()).isEqualTo(0.5);
  }

  @Test
  void errorCarriesCodeInTextAndStructuredContent() throws Exception {
    var failure =
        SchemaException.Code.UNKNOWN_KEYSPACE.get("keyspace", "missing", "allKeyspaces", "shop");
    CommandResult result =
        CommandResult.statusOnlyBuilder(RequestTracing.NO_OP).addThrowable(failure).build();

    ToolResponse response = MemoryResults.error(result);

    assertThat(response.isError()).isTrue();
    assertThat(MemoryResults.firstErrorCode(result)).contains("UNKNOWN_KEYSPACE");
    JsonNode text = MAPPER.readTree(response.content().get(0).asText().text());
    JsonNode structured = MAPPER.valueToTree(response.structuredContent());
    assertThat(text).isEqualTo(structured);
    JsonNode error = structured.at("/errors/0");
    assertThat(error.get("errorCode").asText()).isEqualTo("UNKNOWN_KEYSPACE");
    assertThat(error.get("title").asText()).isNotBlank();
    assertThat(error.get("message").asText()).isNotBlank();
    assertThat(error.size()).isEqualTo(3);
  }

  @Test
  void errorFromApiExceptionCarriesCodeTitleMessage() throws Exception {
    var failure =
        SchemaException.Code.UNKNOWN_KEYSPACE.get("keyspace", "missing", "allKeyspaces", "shop");
    ToolResponse response = MemoryResults.error(failure);

    assertThat(response.isError()).isTrue();
    JsonNode text = MAPPER.readTree(response.content().get(0).asText().text());
    assertThat(text).isEqualTo(MAPPER.valueToTree(response.structuredContent()));
    assertThat(text.at("/errors/0/errorCode").asText()).isEqualTo("UNKNOWN_KEYSPACE");
    assertThat(text.at("/errors/0/message").asText()).isEqualTo(failure.body);
  }

  @Test
  void errorWithKeepsTheErrorsAndAddsFields() throws Exception {
    var failure =
        SchemaException.Code.UNKNOWN_KEYSPACE.get("keyspace", "missing", "allKeyspaces", "shop");
    ToolResponse response =
        MemoryResults.errorWith(
            MemoryResults.error(failure), Map.of("deleted", 3, "results", List.of("a")));

    assertThat(response.isError()).isTrue();
    assertThat(response.content()).hasSize(1);
    JsonNode text = MAPPER.readTree(response.content().get(0).asText().text());
    assertThat(text).isEqualTo(MAPPER.valueToTree(response.structuredContent()));
    assertThat(text.at("/errors/0/errorCode").asText()).isEqualTo("UNKNOWN_KEYSPACE");
    assertThat(text.at("/errors/0/message").asText()).isEqualTo(failure.body);
    assertThat(text.get("deleted").asInt()).isEqualTo(3);
    assertThat(text.get("results")).isEqualTo(MAPPER.readTree("[\"a\"]"));
  }

  @Test
  void firstErrorCodeEmptyWhenNoErrors() throws Exception {
    assertThat(MemoryResults.firstErrorCode(resultWithRows(row(newId(), "")))).isEmpty();
    assertThat(MemoryResults.records(resultWithRows())).isEqualTo(List.of());
  }

  @Test
  void recordsHandlesSingleResponseDataWithNullOrDocument() throws Exception {
    var empty = new CommandResult(new ResponseData.SingleResponseData(null), null, null);
    assertThat(MemoryResults.records(empty)).isEmpty();

    String id = newId();
    var single =
        new CommandResult(
            new ResponseData.SingleResponseData(MAPPER.readTree(row(id, ""))), null, null);
    assertThat(MemoryResults.records(single))
        .hasSize(1)
        .first()
        .extracting(MemoryRecord::memoryId)
        .isEqualTo(id);
  }

  @Test
  void errorRejectsResultWithoutErrors() {
    var empty = new CommandResult(null, null, List.of());
    org.assertj.core.api.Assertions.assertThatIllegalArgumentException()
        .isThrownBy(() -> MemoryResults.error(empty));
  }

  @Test
  void errorWithRejectsNonErrorMissingErrorsOrOverridingErrors() {
    var failure =
        MemoryResults.error(
            SchemaException.Code.UNKNOWN_KEYSPACE.get(
                "keyspace", "missing", "allKeyspaces", "shop"));
    var success = MemoryResults.success(Map.of("ok", true));

    org.assertj.core.api.Assertions.assertThatIllegalArgumentException()
        .isThrownBy(() -> MemoryResults.errorWith(null, Map.of("k", 1)));
    org.assertj.core.api.Assertions.assertThatIllegalArgumentException()
        .isThrownBy(() -> MemoryResults.errorWith(success, Map.of("k", 1)));
    org.assertj.core.api.Assertions.assertThatIllegalArgumentException()
        .isThrownBy(() -> MemoryResults.errorWith(failure, Map.of("errors", List.of())));
    org.assertj.core.api.Assertions.assertThatIllegalArgumentException()
        .isThrownBy(
            () ->
                MemoryResults.errorWith(
                    new ToolResponse(true, List.of(), Map.of("notErrors", 1), Map.of()),
                    Map.of("k", 1)));
  }

  @Test
  void outcomeAndTableSpecEnforceInvariants() {
    var failure =
        MemoryResults.error(
            SchemaException.Code.UNKNOWN_KEYSPACE.get(
                "keyspace", "missing", "allKeyspaces", "shop"));
    var success = MemoryResults.success(Map.of("ok", true));

    org.assertj.core.api.Assertions.assertThatNullPointerException()
        .isThrownBy(() -> MemoryOutcome.failed(null));
    org.assertj.core.api.Assertions.assertThatIllegalArgumentException()
        .isThrownBy(() -> new MemoryOutcome<>("value", failure));
    org.assertj.core.api.Assertions.assertThatIllegalArgumentException()
        .isThrownBy(() -> MemoryOutcome.failed(success));
    assertThat(MemoryOutcome.ok(null).isFailed()).isFalse();

    org.assertj.core.api.Assertions.assertThatIllegalArgumentException()
        .isThrownBy(
            () ->
                new MemoryTableSpec(
                    " ",
                    MemoryCommands::createTable,
                    MemoryCommands.createIndexes(),
                    java.util.Set.of(),
                    MemoryCommands.COLUMNS,
                    false));
    org.assertj.core.api.Assertions.assertThatIllegalArgumentException()
        .isThrownBy(
            () ->
                new MemoryTableSpec(
                    "t",
                    MemoryCommands::createTable,
                    List.of(),
                    java.util.Set.of(),
                    MemoryCommands.COLUMNS,
                    false));
    org.assertj.core.api.Assertions.assertThatIllegalArgumentException()
        .isThrownBy(
            () ->
                new MemoryTableSpec(
                    "t",
                    MemoryCommands::createTable,
                    MemoryCommands.createIndexes(),
                    java.util.Set.of(),
                    java.util.Set.of(),
                    false));
  }
}
