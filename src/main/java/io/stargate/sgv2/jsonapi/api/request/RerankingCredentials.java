package io.stargate.sgv2.jsonapi.api.request;

import static io.stargate.sgv2.jsonapi.util.StringUtil.redact;
import static io.stargate.sgv2.jsonapi.util.StringUtil.requireNonBlank;

import io.stargate.sgv2.jsonapi.api.request.tenant.Tenant;
import java.util.Objects;

/**
 * The credentials to call one reranking provider with.
 *
 * <p>An instance always has a token. When there is no token, there is no instance.
 *
 * @param tenant The tenant of the request. It is also used to fully identify the usage when
 *     creating the {@link io.stargate.sgv2.jsonapi.service.provider.ModelUsage}.
 * @param token The token to send to the reranking provider, never blank.
 */
public record RerankingCredentials(Tenant tenant, String token) {

  public RerankingCredentials {
    Objects.requireNonNull(tenant, "tenant must not be null");
    requireNonBlank(token, "token");
  }

  @Override
  public String toString() {
    // the token is a secret, only print the first 4 chars
    return "RerankingCredentials{tenant=%s, token='%s'}".formatted(tenant, redact(token, 4));
  }
}
