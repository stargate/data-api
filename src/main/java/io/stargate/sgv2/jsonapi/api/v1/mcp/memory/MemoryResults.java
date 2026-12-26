package io.stargate.sgv2.jsonapi.api.v1.mcp.memory;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.quarkiverse.mcp.server.TextContent;
import io.quarkiverse.mcp.server.ToolResponse;
import io.stargate.sgv2.jsonapi.api.model.command.CommandError;
import io.stargate.sgv2.jsonapi.api.model.command.CommandResult;
import io.stargate.sgv2.jsonapi.api.model.command.ResponseData;
import io.stargate.sgv2.jsonapi.exception.APIException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Maps Data API {@link CommandResult}s into {@link MemoryRecord}s and builds the {@link
 * ToolResponse}s returned by the memory tools.
 *
 * <p>Every response carries one JSON text content block, because some MCP clients (for example
 * Claude Code) only show text content and display "(No content)" when only {@code
 * structuredContent} is set. The payload is converted once into a plain Map/List tree, and that
 * same tree is both the {@code structuredContent} and the source of the text, so the two cannot
 * differ.
 */
public final class MemoryResults {
  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final TypeReference<Map<String, Object>> MAP_TYPE = new TypeReference<>() {};

  private MemoryResults() {}

  /**
   * Maps the response documents of a find result into records; {@code $similarity} is the score.
   */
  public static List<MemoryRecord> records(CommandResult result) {
    if (result == null || result.data() == null) {
      return List.of();
    }
    List<JsonNode> docs;
    if (result.data() instanceof ResponseData.SingleResponseData single) {
      JsonNode doc = single.document();
      docs = doc == null || doc.isNull() ? List.of() : List.of(doc);
    } else {
      docs = result.data().getResponseDocuments();
    }
    List<MemoryRecord> records = new ArrayList<>();
    for (JsonNode doc : docs) {
      if (doc == null || doc.isNull()) {
        continue;
      }
      records.add(record(doc));
    }
    return records;
  }

  static MemoryRecord record(JsonNode doc) {
    JsonNode similarity = doc.get("$similarity");
    Double score = similarity != null && similarity.isNumber() ? similarity.asDouble() : null;
    return new MemoryRecord(
        text(doc, MemoryCommands.MEMORY_ID),
        text(doc, MemoryCommands.NAMESPACE),
        text(doc, MemoryCommands.CONTENT),
        metadata(doc.get(MemoryCommands.METADATA)),
        score,
        text(doc, MemoryCommands.CREATED_AT),
        text(doc, MemoryCommands.UPDATED_AT));
  }

  public static ToolResponse success(Map<String, Object> payload) {
    return build(false, payload);
  }

  public static ToolResponse error(CommandResult result) {
    if (result == null || result.errors() == null || result.errors().isEmpty()) {
      throw new IllegalArgumentException("CommandResult must contain at least one error");
    }
    List<Map<String, String>> errors = new ArrayList<>();
    for (CommandError e : result.errors()) {
      errors.add(errorObject(e.errorCode(), e.title(), e.message()));
    }
    return build(true, Map.of("errors", errors));
  }

  public static ToolResponse error(APIException e) {
    return build(true, Map.of("errors", List.of(errorObject(e.code, e.title, e.body))));
  }

  /**
   * The error {@code failure} with {@code fields} added beside its {@code errors}. It is for an
   * operation that changed something before it failed, so the caller can see what was changed.
   */
  public static ToolResponse errorWith(ToolResponse failure, Map<String, ?> fields) {
    if (failure == null || !failure.isError()) {
      throw new IllegalArgumentException("failure must be an error ToolResponse");
    }
    if (fields == null) {
      throw new IllegalArgumentException("fields must not be null");
    }
    if (fields.containsKey("errors")) {
      throw new IllegalArgumentException("fields must not override 'errors'");
    }
    if (!(failure.structuredContent() instanceof Map<?, ?> content)
        || !content.containsKey("errors")) {
      throw new IllegalArgumentException("failure must contain structured 'errors'");
    }
    Map<String, Object> payload = new LinkedHashMap<>();
    content.forEach((key, value) -> payload.put(String.valueOf(key), value));
    payload.putAll(fields);
    return build(true, payload);
  }

  public static Optional<String> firstErrorCode(CommandResult result) {
    if (result == null || result.errors() == null || result.errors().isEmpty()) {
      return Optional.empty();
    }
    return Optional.ofNullable(result.errors().get(0).errorCode());
  }

  private static Map<String, String> errorObject(String code, String title, String message) {
    Map<String, String> error = new LinkedHashMap<>();
    error.put("errorCode", code);
    error.put("title", title);
    error.put("message", message);
    return error;
  }

  private static ToolResponse build(boolean isError, Map<String, ?> payload) {
    // Convert once so structuredContent and the text block come from the same tree.
    Map<String, Object> tree = MAPPER.convertValue(payload, MAP_TYPE);
    String json;
    try {
      json = MAPPER.writeValueAsString(tree);
    } catch (JsonProcessingException e) {
      throw new IllegalStateException("Could not serialize memory tool payload", e);
    }
    return new ToolResponse(isError, List.of(new TextContent(json)), tree, Map.of());
  }

  private static String text(JsonNode doc, String field) {
    JsonNode n = doc.get(field);
    return n == null || n.isNull() ? null : n.asText();
  }

  private static Map<String, String> metadata(JsonNode node) {
    Map<String, String> out = new LinkedHashMap<>();
    if (node != null && node.isObject()) {
      node.fields()
          .forEachRemaining(
              e ->
                  out.put(
                      e.getKey(),
                      e.getValue().isTextual() ? e.getValue().asText() : e.getValue().toString()));
    }
    return out;
  }
}
