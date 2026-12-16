package io.stargate.sgv2.jsonapi.api.request;

import static io.stargate.sgv2.jsonapi.util.StringUtil.requireNonBlank;

import io.stargate.sgv2.jsonapi.api.request.tenant.Tenant;
import java.util.Objects;

/**
 * The credentials to call one reranking provider with.
 *
 * @param tenant The tenant of the request. It is also used to fully identify the usage when
 *     creating the {@link io.stargate.sgv2.jsonapi.service.provider.ModelUsage}.
 * @param apiKey The key to send to the reranking provider, never blank.
 */
public record RerankingCredentials(Tenant tenant, String apiKey) {

  public RerankingCredentials {
    Objects.requireNonNull(tenant, "tenant must not be null");
    requireNonBlank(apiKey, "apiKey");
  }

  @Override
  public String toString() {
    // the key is a secret, do not print it
    return "RerankingCredentials{tenant=%s, apiKey='REDACTED'}".formatted(tenant);
  }
}
