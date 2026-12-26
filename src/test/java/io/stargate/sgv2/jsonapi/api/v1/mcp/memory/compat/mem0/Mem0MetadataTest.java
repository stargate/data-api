package io.stargate.sgv2.jsonapi.api.v1.mcp.memory.compat.mem0;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.Map;
import org.junit.jupiter.api.Test;

public class Mem0MetadataTest {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  private static JsonNode json(String text) throws Exception {
    return MAPPER.readTree(text);
  }

  @Test
  void numbersBooleansNullAndObjectsRoundTrip() throws Exception {
    JsonNode metadata =
        json(
            "{\"n\":42,\"d\":1.5,\"b\":true,\"z\":null,\"o\":{\"a\":[1,2],\"b\":\"x\"},\"l\":[1]}");
    Map<String, String> stored = Mem0Metadata.encode(metadata);
    assertThat(stored)
        .containsEntry("n", "42")
        .containsEntry("d", "1.5")
        .containsEntry("b", "true")
        .containsEntry("z", "null")
        .containsEntry("o", "{\"a\":[1,2],\"b\":\"x\"}")
        .containsEntry("l", "[1]");
    assertThat((JsonNode) Mem0Metadata.decode(stored)).isEqualTo(metadata);
  }

  @Test
  void stringsRoundTrip() throws Exception {
    JsonNode metadata = json("{\"s\":\"v\",\"num\":\"42\",\"q\":\"say \\\"hi\\\"\",\"e\":\"\"}");
    Map<String, String> stored = Mem0Metadata.encode(metadata);
    // A string keeps its quotes, so the text "42" stays distinguishable from the number 42.
    assertThat(stored)
        .containsEntry("s", "\"v\"")
        .containsEntry("num", "\"42\"")
        .containsEntry("e", "\"\"");
    assertThat((JsonNode) Mem0Metadata.decode(stored)).isEqualTo(metadata);
  }

  @Test
  void unparsableStoredValueReadsAsString() {
    ObjectNode decoded =
        Mem0Metadata.decode(
            Map.of("plain", "hello", "empty", "", "half", "{\"a\":", "trailing", "1 2"));
    assertThat(decoded.get("plain").isTextual()).isTrue();
    assertThat(decoded.get("plain").asText()).isEqualTo("hello");
    assertThat(decoded.get("empty").asText()).isEmpty();
    assertThat(decoded.get("half").asText()).isEqualTo("{\"a\":");
    assertThat(decoded.get("trailing").asText()).isEqualTo("1 2");
  }

  @Test
  void nullAndMissingMetadataEncodeToEmptyMap() {
    assertThat(Mem0Metadata.encode(null)).isEmpty();
    assertThat(Mem0Metadata.encode(MAPPER.nullNode())).isEmpty();
    assertThat(Mem0Metadata.encode(MAPPER.missingNode())).isEmpty();
  }

  @Test
  void nonObjectMetadataIsRejected() throws Exception {
    assertThatThrownBy(() -> Mem0Metadata.encode(json("[1]")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("metadata");
    assertThatThrownBy(() -> Mem0Metadata.encode(json("\"x\"")))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void keysAreKeptAsGiven() throws Exception {
    Map<String, String> stored = Mem0Metadata.encode(json("{\" Mixed Key \":1,\"a.b\":2}"));
    assertThat(stored.keySet()).containsExactlyInAnyOrder(" Mixed Key ", "a.b");
  }

  @Test
  void nullStoredMapDecodesToEmptyObject() {
    assertThat(Mem0Metadata.decode(null)).isEmpty();
  }
}
