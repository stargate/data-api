package io.stargate.sgv2.jsonapi.api.v1.mcp.memory.compat.mem0;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.Map;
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
  void scopeWithOneIdFiltersOnIt() throws Exception {
    assertThat((JsonNode) new Mem0Scope(Map.of("app_id", "app1"), null, null, null).toFilter())
        .isEqualTo(MAPPER.readTree("{\"app_id\":\"app1\"}"));
  }
}
