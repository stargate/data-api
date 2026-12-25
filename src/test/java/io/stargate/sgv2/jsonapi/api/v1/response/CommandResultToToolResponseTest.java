package io.stargate.sgv2.jsonapi.api.v1.response;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import io.quarkiverse.mcp.server.MetaKey;
import io.quarkiverse.mcp.server.ToolResponse;
import io.stargate.sgv2.jsonapi.api.model.command.CommandResult;
import io.stargate.sgv2.jsonapi.api.model.command.CommandStatus;
import io.stargate.sgv2.jsonapi.api.model.command.tracing.RequestTracing;
import io.vertx.core.json.Json;
import io.vertx.core.json.JsonObject;
import org.junit.jupiter.api.Test;

/**
 * Unit tests for {@link CommandResult#toToolResponse()} verifying the CommandResult → ToolResponse
 * mapping logic.
 */
public class CommandResultToToolResponseTest {

  @Test
  void successWithStatusOnly() {
    // Arrange: a DDL-style result with status and no errors or data
    var commandResult =
        CommandResult.statusOnlyBuilder(RequestTracing.NO_OP)
            .addStatus(CommandStatus.OK, 1)
            .build();

    // Act
    ToolResponse response = commandResult.toToolResponse();

    // Assert: no error, status should be in the text, structuredContent and _meta
    assertFalse(response.isError());
    assertThat(visibleResult(response)).isEqualTo(new JsonObject("{\"status\":{\"ok\":1}}"));
    assertNotNull(response._meta());
    assertNotNull(response._meta().get(MetaKey.of("status")));
  }

  @Test
  void successWithStatusAndData() {
    // Arrange: a result with data and status
    var commandResult =
        CommandResult.singleDocumentBuilder(RequestTracing.NO_OP)
            .addStatus(CommandStatus.DELETED_COUNT, 0)
            .addDocument(null)
            .build();

    // Act
    ToolResponse response = commandResult.toToolResponse();

    // Assert: no error, data and status in the text and structuredContent, status also in _meta
    assertFalse(response.isError());
    assertThat(visibleResult(response))
        .isEqualTo(new JsonObject("{\"document\":null,\"status\":{\"deletedCount\":0}}"));
    assertNotNull(response._meta());
    assertNotNull(response._meta().get(MetaKey.of("status")));
  }

  @Test
  void failWithErrorOnly() {
    // Arrange: a result that contains errors
    var commandResult =
        CommandResult.statusOnlyBuilder(RequestTracing.NO_OP)
            .addThrowable(new RuntimeException("test error"))
            .build();

    // Act
    ToolResponse response = commandResult.toToolResponse();

    // Assert: should be an error in the text and structuredContent, no _meta
    assertThat(response._meta()).isEmpty();
    assertTrue(response.isError());
    assertThat(visibleResult(response).fieldNames()).containsExactly("errors");
  }

  @Test
  void failWithErrorAndStatus() {
    // Arrange: a result that contains errors and status
    var commandResult =
        CommandResult.statusOnlyBuilder(RequestTracing.NO_OP)
            .addStatus(CommandStatus.INSERTED_IDS, 1)
            .addThrowable(new RuntimeException("test error"))
            .build();

    // Act
    ToolResponse response = commandResult.toToolResponse();

    // Assert: the error and the status that explains what was done before it are both visible
    assertTrue(response.isError());
    assertThat(visibleResult(response).fieldNames()).containsExactly("status", "errors");
    assertNotNull(response._meta());
    assertNotNull(response._meta().get(MetaKey.of("status")));
  }

  /** Clients read either the text or the structured content, so the two must hold the same JSON. */
  private static JsonObject visibleResult(ToolResponse response) {
    assertThat(response.content()).hasSize(1);
    var text = new JsonObject(response.firstContent().asText().text());
    assertThat(new JsonObject(Json.encode(response.structuredContent()))).isEqualTo(text);
    return text;
  }
}
