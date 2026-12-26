package io.stargate.sgv2.jsonapi.api.v1.mcp.memory.compat;

import static org.assertj.core.api.Assertions.assertThat;

import io.quarkiverse.mcp.server.TextContent;
import io.quarkiverse.mcp.server.ToolResponse;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.MemoryOutcome;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;

public class CompatArgsTest {

  private static String text(ToolResponse r) {
    return ((TextContent) r.content().get(0)).text();
  }

  @Test
  void notSupportedNamesToolAndArgument() {
    ToolResponse r = CompatArgs.notSupported("search", "rerank", "not available");
    assertThat(r.isError()).isTrue();
    assertThat(text(r))
        .contains("MCP_MEMORY_ARGUMENT_NOT_SUPPORTED")
        .contains("search")
        .contains("rerank")
        .contains("not available")
        .contains("Omit 'rerank'");
  }

  @Test
  void blankValueIsInvalid() {
    for (String blank : new String[] {"", "   ", "\t"}) {
      Optional<ToolResponse> r = CompatArgs.requireNonBlank("user_id", blank);
      assertThat(r).isPresent();
      assertThat(r.get().isError()).isTrue();
      assertThat(text(r.get())).contains("MCP_MEMORY_INVALID_ARGUMENT").contains("user_id");
    }
  }

  @Test
  void nullValueIsAllowed() {
    assertThat(CompatArgs.requireNonBlank("user_id", null)).isEmpty();
    assertThat(CompatArgs.requireNonBlank("user_id", "alice")).isEmpty();
  }

  @Test
  void oneOfConflictNamesBoth() {
    MemoryOutcome<String> o = CompatArgs.oneOf("userId", "a", "user_id", "b");
    assertThat(o.isFailed()).isTrue();
    assertThat(o.failure().isError()).isTrue();
    assertThat(text(o.failure()))
        .contains("MCP_MEMORY_INVALID_ARGUMENT")
        .contains("userId")
        .contains("user_id");
  }

  @Test
  void oneOfSameValueIsFine() {
    assertThat(CompatArgs.oneOf("a", "x", "b", "x").value()).isEqualTo("x");
    assertThat(CompatArgs.oneOf("a", "x", "b", null).value()).isEqualTo("x");
    assertThat(CompatArgs.oneOf("a", null, "b", "y").value()).isEqualTo("y");
    MemoryOutcome<String> none = CompatArgs.oneOf("a", null, "b", null);
    assertThat(none.isFailed()).isFalse();
    assertThat(none.value()).isNull();
  }

  @Test
  void nonUuidDoesNotParse() {
    assertThat(CompatArgs.parseUuid("not-a-uuid")).isEmpty();
    assertThat(CompatArgs.parseUuid(null)).isEmpty();
    assertThat(CompatArgs.parseUuid(" ")).isEmpty();
    assertThat(CompatArgs.parseUuid("1-1-1-1-1")).isEmpty();
    assertThat(CompatArgs.parseUuid("1-1-1-1-1-1")).isEmpty();
    UUID id = UUID.randomUUID();
    assertThat(CompatArgs.parseUuid(" " + id + " ")).contains(id);
    assertThat(CompatArgs.parseUuid(id.toString().toUpperCase())).contains(id);
    assertThat(CompatArgs.parseUuid(id.toString())).contains(id);
  }
}
