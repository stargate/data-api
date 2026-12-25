package io.stargate.sgv2.jsonapi.service.embedding.operation;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;

import io.stargate.sgv2.jsonapi.api.request.EmbeddingCredentials;
import io.stargate.sgv2.jsonapi.api.request.tenant.Tenant;
import io.stargate.sgv2.jsonapi.config.DatabaseType;
import io.stargate.sgv2.jsonapi.exception.EmbeddingProviderException;
import io.stargate.sgv2.jsonapi.service.embedding.configuration.EmbeddingProvidersConfig;
import io.stargate.sgv2.jsonapi.service.embedding.configuration.EmbeddingProvidersConfigImpl;
import io.stargate.sgv2.jsonapi.service.embedding.configuration.ServiceConfigStore;
import io.stargate.sgv2.jsonapi.service.provider.ApiModelSupport;
import io.stargate.sgv2.jsonapi.service.provider.ModelProvider;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class NvidiaEmbeddingProviderTest {
  private static final Tenant TENANT = Tenant.create(DatabaseType.CASSANDRA, null);

  private static NvidiaEmbeddingProvider createProvider(
      NvidiaEmbeddingProvider.NvidiaEmbeddingProviderClient client) {
    var modelConfig =
        new EmbeddingProvidersConfigImpl.EmbeddingProviderConfigImpl.ModelConfigImpl(
            "NV-Embed-QA",
            new ApiModelSupport.ApiModelSupportImpl(
                ApiModelSupport.SupportStatus.SUPPORTED, Optional.empty()),
            Optional.of(1024),
            List.of(),
            Map.of(),
            Optional.empty());
    var requestProperties =
        new EmbeddingProvidersConfigImpl.EmbeddingProviderConfigImpl.RequestPropertiesImpl(
            0, 10, 1000, 1000, 0.5, Optional.empty(), Optional.empty(), Optional.empty(), 10);
    EmbeddingProvidersConfig.EmbeddingProviderConfig providerConfig =
        new EmbeddingProvidersConfigImpl.EmbeddingProviderConfigImpl(
            ModelProvider.NVIDIA.apiName(),
            true,
            Optional.of("http://127.0.0.1:1/v1/embeddings"),
            false,
            Map.of(),
            List.of(),
            requestProperties,
            List.of());
    var serviceConfig =
        new ServiceConfigStore.ServiceConfig(
            ModelProvider.NVIDIA,
            "http://127.0.0.1:1/v1/embeddings",
            Optional.empty(),
            new ServiceConfigStore.ServiceRequestProperties(
                requestProperties.atMostRetries(),
                requestProperties.initialBackOffMillis(),
                requestProperties.readTimeoutMillis(),
                requestProperties.maxBackOffMillis(),
                requestProperties.jitter(),
                requestProperties.taskTypeRead(),
                requestProperties.taskTypeStore(),
                requestProperties.maxBatchSize()),
            Map.of());
    return new NvidiaEmbeddingProvider(
        providerConfig, modelConfig, serviceConfig, 1024, null, client);
  }

  @Test
  void vectorizeRejectsMissingApiKeyAndAuthTokenInsteadOfSendingBearerNull() {
    var client = mock(NvidiaEmbeddingProvider.NvidiaEmbeddingProviderClient.class);
    var provider = createProvider(client);
    var credentials =
        new EmbeddingCredentials(
            TENANT, Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty());

    assertThatThrownBy(
            () ->
                provider.vectorize(
                    0, List.of("hello"), credentials, EmbeddingProvider.EmbeddingRequestType.INDEX))
        .isInstanceOf(EmbeddingProviderException.class)
        .satisfies(
            failure -> {
              var error = (EmbeddingProviderException) failure;
              assertThat(error.code)
                  .isEqualTo(
                      EmbeddingProviderException.Code
                          .EMBEDDING_PROVIDER_AUTHENTICATION_KEYS_NOT_PROVIDED
                          .name());
              assertThat(error.body).contains("nvidia", "x-embedding-api-key");
            });
    verifyNoInteractions(client);
  }

  @ParameterizedTest
  @ValueSource(strings = {"", "  "})
  void vectorizeRejectsBlankApiKeyWhenAuthTokenIsAbsent(String blankKey) {
    var client = mock(NvidiaEmbeddingProvider.NvidiaEmbeddingProviderClient.class);
    var provider = createProvider(client);
    var credentials =
        new EmbeddingCredentials(
            TENANT, Optional.of(blankKey), Optional.empty(), Optional.empty(), Optional.empty());

    assertThatThrownBy(
            () ->
                provider.vectorize(
                    0,
                    List.of("hello"),
                    credentials,
                    EmbeddingProvider.EmbeddingRequestType.SEARCH))
        .isInstanceOf(EmbeddingProviderException.class)
        .satisfies(
            failure ->
                assertThat(((EmbeddingProviderException) failure).code)
                    .isEqualTo(
                        EmbeddingProviderException.Code
                            .EMBEDDING_PROVIDER_AUTHENTICATION_KEYS_NOT_PROVIDED
                            .name()));
    verifyNoInteractions(client);
  }
}
