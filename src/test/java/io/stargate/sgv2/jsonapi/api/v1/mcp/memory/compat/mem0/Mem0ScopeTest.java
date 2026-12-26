package io.stargate.sgv2.jsonapi.api.v1.mcp.memory.compat.mem0;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

class Mem0ScopeTest {
  private static final ObjectMapper MAPPER = new ObjectMapper();

  /** A scope with no id would be the filter {@code {}}, which selects every memory. */
  @Test
  void scopeWithoutIdsIsRefused() {
    assertThatThrownBy(() -> new Mem0Scope(Map.of(), null, null, Map.of("k", "\"v\"")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("at least one id");
    assertThatThrownBy(() -> new Mem0Scope(null, null, null, null))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("at least one id");
  }

  @Test
  void scopeValidatesIdColumnsValuesAndMetadata() {
    assertThatThrownBy(() -> new Mem0Scope(Map.of("bogus", Set.of("a")), null, null, null))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Unknown Mem0 id column");
    assertThatThrownBy(() -> new Mem0Scope(Map.of("user_id", Set.of()), null, null, null))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new Mem0Scope(Map.of("user_id", Set.of("  ")), null, null, null))
        .isInstanceOf(IllegalArgumentException.class);
    Map<String, String> nullMeta = new HashMap<>();
    nullMeta.put("k", null);
    assertThatThrownBy(() -> new Mem0Scope(Map.of("user_id", Set.of("a")), null, null, nullMeta))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void scopeWithSingleAndMultiValueIdsFiltersAppropriately() throws Exception {
    assertThat(
            (JsonNode) Mem0Scope.ofExactIds(Map.of("app_id", "app1"), null, null, null).toFilter())
        .isEqualTo(MAPPER.readTree("{\"app_id\":\"app1\"}"));

    Mem0Scope multi =
        new Mem0Scope(
            Map.of("user_id", new LinkedHashSet<>(List.of("a", "b")), "app_id", Set.of("app1")),
            null,
            null,
            null);
    assertThat((JsonNode) multi.toFilter())
        .isEqualTo(MAPPER.readTree("{\"user_id\":{\"$in\":[\"a\",\"b\"]},\"app_id\":\"app1\"}"));
    assertThat(multi.expressionCount()).isEqualTo(2);
  }
}
