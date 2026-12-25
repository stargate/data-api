package io.stargate.sgv2.jsonapi.config.feature;

import static org.assertj.core.api.Assertions.assertThat;

import io.smallrye.config.EnvConfigSource;
import io.smallrye.config.SmallRyeConfigBuilder;
import io.smallrye.config.source.yaml.YamlConfigSource;
import io.stargate.sgv2.jsonapi.api.request.RequestContext;
import io.vertx.core.MultiMap;
import java.io.IOException;
import java.nio.file.Path;
import java.util.Locale;
import java.util.Map;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/** Reads the flags through the {@code application.yaml} that ships with the server. */
class FeaturesConfigTest {

  @ParameterizedTest
  @EnumSource(ApiFeature.class)
  void environmentVariableSetsFlag(ApiFeature feature) throws IOException {
    var changed = !feature.enabledByDefault();
    var name =
        "STARGATE_FEATURE_FLAGS_"
            + feature.featureName().replace('-', '_').toUpperCase(Locale.ROOT);

    var config = featuresConfig(Map.of(name, String.valueOf(changed)));

    assertThat(ApiFeatures.fromConfigAndRequest(config, null).isFeatureEnabled(feature))
        .isEqualTo(changed);
  }

  /** A flag listed with no value is undefined, so a request header can still set it. */
  @ParameterizedTest
  @EnumSource(ApiFeature.class)
  void requestHeaderSetsFlagWhenNotConfigured(ApiFeature feature) throws IOException {
    var changed = !feature.enabledByDefault();
    var headers =
        MultiMap.caseInsensitiveMultiMap().add(feature.httpHeaderName(), String.valueOf(changed));

    var features =
        ApiFeatures.fromConfigAndRequest(
            featuresConfig(Map.of()), new RequestContext.HttpHeaderAccess(headers));

    assertThat(features.isFeatureEnabled(feature)).isEqualTo(changed);
  }

  private static FeaturesConfig featuresConfig(Map<String, String> environment) throws IOException {
    var yaml = Path.of("src/main/resources/application.yaml").toUri().toURL();
    return new SmallRyeConfigBuilder()
        .withMapping(FeaturesConfig.class)
        .withSources(new YamlConfigSource(yaml), new EnvConfigSource(environment, 300))
        .withValidateUnknown(false)
        .build()
        .getConfigMapping(FeaturesConfig.class);
  }
}
