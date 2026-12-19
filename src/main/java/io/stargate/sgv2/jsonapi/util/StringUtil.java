package io.stargate.sgv2.jsonapi.util;

import java.util.Optional;

public class StringUtil {

  private StringUtil() {}

  public static String normalizeOptionalString(String string) {
    return string == null || string.isBlank() ? "" : string;
  }

  public static String normalizeOptionalString(Optional<String> string) {
    return normalizeOptionalString(string.orElse(""));
  }

  public static boolean isNullOrBlank(String string) {
    return string == null || string.isBlank();
  }

  /**
   * Returns {@code value} unchanged if it is non-null and not blank; otherwise throws {@link
   * IllegalArgumentException} naming the offending {@code name}.
   */
  public static String requireNonBlank(String value, String name) {
    if (isNullOrBlank(value)) {
      throw new IllegalArgumentException(name + " must not be null or blank");
    }
    return value;
  }

  /** Same as {@link #redact(String, int)}, but keeps no chars. */
  public static String redact(String secret) {
    return redact(secret, 0);
  }

  /**
   * Makes a secret safe to print, e.g. in a log.
   *
   * <p>Keep the first 4 chars of a token to see if its value makes sense. They often show the
   * scheme, e.g. <code>nvapi-</code>, and they are not enough to use the token.
   *
   * @param secret The secret to print, null prints as "null".
   * @param keepChars The number of chars to keep from the start of the secret, 0 to keep none.
   * @return "REDACTED" when no chars are kept, otherwise the first chars and "...". A secret that
   *     is not longer than <code>keepChars</code> is not changed.
   */
  public static String redact(String secret, int keepChars) {
    if (secret == null) {
      return "null";
    }
    if (keepChars <= 0) {
      return "REDACTED";
    }
    return secret.length() <= keepChars ? secret : secret.substring(0, keepChars) + "...";
  }
}
