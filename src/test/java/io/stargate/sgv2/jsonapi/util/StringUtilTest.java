package io.stargate.sgv2.jsonapi.util;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** Tests for {@link StringUtil}. */
class StringUtilTest {

  @ParameterizedTest(name = "secret=''{0}'', keepChars={1}")
  @CsvSource(
      nullValues = "<null>",
      value = {
        // longer than keepChars, so the rest is cut
        "nvapi-secret, 4, nvap...",
        "abcde, 4, abcd...",
        // not longer than keepChars, so there is nothing to cut
        "abcd, 4, abcd",
        "a, 4, a",
        "'', 4, ''",
        // keeps no chars, and does not tell if the secret is empty
        "nvapi-secret, 0, REDACTED",
        "'', 0, REDACTED",
        // there is no secret
        "<null>, 4, null",
        "<null>, 0, null"
      })
  void redactKeepsFirstChars(String secret, int keepChars, String expected) {
    assertThat(StringUtil.redact(secret, keepChars)).isEqualTo(expected);
  }

  @Test
  void redactKeepsNoCharsByDefault() {
    assertThat(StringUtil.redact("nvapi-secret")).isEqualTo("REDACTED");
  }
}
