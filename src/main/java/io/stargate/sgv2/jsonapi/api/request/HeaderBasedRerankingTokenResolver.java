package io.stargate.sgv2.jsonapi.api.request;

import io.stargate.sgv2.jsonapi.config.constants.HttpConstants;
import io.vertx.core.http.HttpServerRequest;
import io.vertx.ext.web.RoutingContext;
import java.util.Optional;

/** Reads the token for the reranking provider from the request headers. */
public class HeaderBasedRerankingTokenResolver {

  /**
   * Reads the token from the {@link HttpConstants#RERANKING_AUTHENTICATION_TOKEN_HEADER_NAME}
   * header.
   *
   * @return The value of the header, or empty when the request does not have the header.
   */
  public static Optional<String> resolveRerankingToken(RoutingContext context) {
    HttpServerRequest request = context.request();
    String rerankingToken =
        request.getHeader(HttpConstants.RERANKING_AUTHENTICATION_TOKEN_HEADER_NAME);
    return Optional.ofNullable(rerankingToken);
  }
}
