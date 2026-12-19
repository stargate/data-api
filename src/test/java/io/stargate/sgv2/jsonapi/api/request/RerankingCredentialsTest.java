package io.stargate.sgv2.jsonapi.api.request;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.stargate.sgv2.jsonapi.TestConstants;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

/** Tests for {@link RerankingCredentials}. */
class RerankingCredentialsTest {

  private final TestConstants TEST_CONSTANTS = new TestConstants();

  @ParameterizedTest
  @NullAndEmptySource
  @ValueSource(strings = "  ")
  void rejectsMissingToken(String token) {
    assertThatThrownBy(() -> new RerankingCredentials(TEST_CONSTANTS.TENANT, token))
        .isExactlyInstanceOf(IllegalArgumentException.class)
        .hasMessage("token must not be null or blank");
  }

  @Test
  void toStringDoesNotPrintFullToken() {
    var credentials = new RerankingCredentials(TEST_CONSTANTS.TENANT, "secret-token");

    assertThat(credentials.toString())
        .isEqualTo(
            "RerankingCredentials{tenant=%s, token='secr...'}".formatted(TEST_CONSTANTS.TENANT));
  }
}
