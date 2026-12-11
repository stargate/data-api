package io.stargate.sgv2.jsonapi.api.v1.mcp.memory.compat.mem0;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Converts Mem0 metadata between JSON and the {@code map<text,text>} column. Each value is stored
 * as its JSON text, so a string {@code "v"} is stored with its quotes and numbers, booleans, null
 * and objects keep their type on the way back.
 */
public final class Mem0Metadata {

  private static final ObjectMapper MAPPER =
      new ObjectMapper().enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

  private Mem0Metadata() {}

  /**
   * Encodes a metadata object. Null, JSON null and a missing node give an empty map; keys are kept
   * as given.
   *
   * @throws IllegalArgumentException when {@code metadata} is not an object
   */
  public static Map<String, String> encode(JsonNode metadata) {
    Map<String, String> encoded = new LinkedHashMap<>();
    if (metadata == null || metadata.isNull() || metadata.isMissingNode()) {
      return encoded;
    }
    if (!metadata.isObject()) {
      throw new IllegalArgumentException("'metadata' must be an object.");
    }
    Iterator<Map.Entry<String, JsonNode>> fields = metadata.fields();
    while (fields.hasNext()) {
      Map.Entry<String, JsonNode> field = fields.next();
      encoded.put(field.getKey(), encodeValue(field.getValue()));
    }
    return encoded;
  }

  /** The stored form of one metadata value: its JSON text. */
  public static String encodeValue(JsonNode value) {
    return value == null ? "null" : value.toString();
  }

  /** Decodes a stored map. A value that does not parse as JSON comes back as a plain string. */
  public static ObjectNode decode(Map<String, String> stored) {
    ObjectNode decoded = JsonNodeFactory.instance.objectNode();
    if (stored == null) {
      return decoded;
    }
    stored.forEach((key, text) -> decoded.set(key, decodeValue(text)));
    return decoded;
  }

  private static JsonNode decodeValue(String text) {
    if (text == null) {
      return JsonNodeFactory.instance.nullNode();
    }
    try {
      JsonNode parsed = MAPPER.readTree(text);
      if (parsed != null && !parsed.isMissingNode()) {
        return parsed;
      }
    } catch (JsonProcessingException e) {
      // not JSON text: fall through to a plain string
    }
    return JsonNodeFactory.instance.textNode(text);
  }
}
