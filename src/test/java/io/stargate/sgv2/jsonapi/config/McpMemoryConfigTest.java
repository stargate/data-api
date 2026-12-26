package io.stargate.sgv2.jsonapi.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class McpMemoryConfigTest {

  private static McpMemoryConfig.Vectorize vectorize(
      String provider, String modelName, Integer dimension) {
    return new McpMemoryConfig.Vectorize() {
      @Override
      public Optional<String> provider() {
        return Optional.ofNullable(provider);
      }

      @Override
      public Optional<String> modelName() {
        return Optional.ofNullable(modelName);
      }

      @Override
      public Optional<Integer> dimension() {
        return Optional.ofNullable(dimension);
      }
    };
  }

  @Test
  void allUnsetPassesValidationAndIsNotConfigured() {
    var empty = vectorize(null, null, null);
    assertThatCode(() -> McpMemoryConfig.validate(empty)).doesNotThrowAnyException();
    assertThat(McpMemoryConfig.isConfigured(empty)).isFalse();
  }

  @Test
  void allValidPassesValidationAndIsConfigured() {
    var valid = vectorize("nvidia", "NV-Embed-QA", 1024);
    assertThatCode(() -> McpMemoryConfig.validate(valid)).doesNotThrowAnyException();
    assertThat(McpMemoryConfig.isConfigured(valid)).isTrue();
  }

  @Test
  void partialConfigurationFailsValidation() {
    for (var partial :
        new McpMemoryConfig.Vectorize[] {
          vectorize("nvidia", null, null),
          vectorize(null, "NV-Embed-QA", null),
          vectorize(null, null, 1024),
          vectorize("nvidia", "NV-Embed-QA", null),
          vectorize("nvidia", null, 1024),
          vectorize(null, "NV-Embed-QA", 1024)
        }) {
      assertThatIllegalArgumentException()
          .isThrownBy(() -> McpMemoryConfig.validate(partial))
          .withMessageContaining("stargate.jsonapi.mcp.memory.vectorize.provider")
          .withMessageContaining("stargate.jsonapi.mcp.memory.vectorize.model-name")
          .withMessageContaining("stargate.jsonapi.mcp.memory.vectorize.dimension");
      assertThat(McpMemoryConfig.isConfigured(partial)).isFalse();
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"", "   "})
  void blankProviderOrModelFailsValidation(String blank) {
    var blankProvider = vectorize(blank, "NV-Embed-QA", 1024);
    assertThatIllegalArgumentException()
        .isThrownBy(() -> McpMemoryConfig.validate(blankProvider))
        .withMessageContaining("stargate.jsonapi.mcp.memory.vectorize.provider");
    assertThat(McpMemoryConfig.isConfigured(blankProvider)).isFalse();

    var blankModel = vectorize("nvidia", blank, 1024);
    assertThatIllegalArgumentException()
        .isThrownBy(() -> McpMemoryConfig.validate(blankModel))
        .withMessageContaining("stargate.jsonapi.mcp.memory.vectorize.model-name");
    assertThat(McpMemoryConfig.isConfigured(blankModel)).isFalse();
  }

  @ParameterizedTest
  @ValueSource(ints = {0, -1, -1024})
  void nonPositiveDimensionFailsValidation(int dimension) {
    var invalid = vectorize("nvidia", "NV-Embed-QA", dimension);
    assertThatIllegalArgumentException()
        .isThrownBy(() -> McpMemoryConfig.validate(invalid))
        .withMessageContaining("stargate.jsonapi.mcp.memory.vectorize.dimension");
    assertThat(McpMemoryConfig.isConfigured(invalid)).isFalse();
  }
}
