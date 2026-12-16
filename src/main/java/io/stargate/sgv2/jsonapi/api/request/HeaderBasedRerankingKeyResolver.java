package io.stargate.sgv2.jsonapi.api.request;

import io.stargate.sgv2.jsonapi.config.constants.HttpConstants;
import io.vertx.core.http.HttpServerRequest;
import io.vertx.ext.web.RoutingContext;
import java.util.Optional;

/** Reads the key for the reranking provider from the request headers. */
public class HeaderBasedRerankingKeyResolver {

  /**
   * Reads the key from the <code>reranking-api-key</code> header.
   *
   * @return The key, or empty when the header is missing or blank.
   */
  public static Optional<String> resolveRerankingKey(RoutingContext context) {
    HttpServerRequest request = context.request();
    String rerankingApiKey =
        request.getHeader(HttpConstants.RERANKING_AUTHENTICATION_TOKEN_HEADER_NAME);
    return Optional.ofNullable(rerankingApiKey).filter(key -> !key.isBlank());
  }
}
