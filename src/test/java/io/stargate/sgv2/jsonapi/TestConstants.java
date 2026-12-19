package io.stargate.sgv2.jsonapi;

import static io.stargate.sgv2.jsonapi.util.CqlIdentifierUtil.cqlIdentifierFromUserInput;
import static io.stargate.sgv2.jsonapi.util.CqlIdentifierUtil.cqlIdentifierToCQL;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.micrometer.core.instrument.MeterRegistry;
import io.stargate.sgv2.jsonapi.api.model.command.CommandConfig;
import io.stargate.sgv2.jsonapi.api.model.command.CommandContext;
import io.stargate.sgv2.jsonapi.api.model.command.CommandName;
import io.stargate.sgv2.jsonapi.api.request.EmbeddingCredentials;
import io.stargate.sgv2.jsonapi.api.request.RequestContext;
import io.stargate.sgv2.jsonapi.api.request.UserAgent;
import io.stargate.sgv2.jsonapi.api.request.tenant.Tenant;
import io.stargate.sgv2.jsonapi.api.request.tenant.TenantFactory;
import io.stargate.sgv2.jsonapi.config.DatabaseType;
import io.stargate.sgv2.jsonapi.config.constants.DocumentConstants;
import io.stargate.sgv2.jsonapi.config.feature.ApiFeatures;
import io.stargate.sgv2.jsonapi.metrics.JsonProcessingMetricsReporter;
import io.stargate.sgv2.jsonapi.service.billing.Billing;
import io.stargate.sgv2.jsonapi.service.cqldriver.CQLSessionCache;
import io.stargate.sgv2.jsonapi.service.cqldriver.executor.*;
import io.stargate.sgv2.jsonapi.service.embedding.operation.EmbeddingProvider;
import io.stargate.sgv2.jsonapi.service.embedding.operation.EmbeddingProviderFactory;
import io.stargate.sgv2.jsonapi.service.provider.ApiModelSupport;
import io.stargate.sgv2.jsonapi.service.reranking.configuration.RerankingProvidersConfig;
import io.stargate.sgv2.jsonapi.service.reranking.configuration.RerankingProvidersConfig.RerankingProviderConfig.AuthenticationConfig;
import io.stargate.sgv2.jsonapi.service.reranking.configuration.RerankingProvidersConfig.RerankingProviderConfig.AuthenticationType;
import io.stargate.sgv2.jsonapi.service.reranking.configuration.RerankingProvidersConfigImpl;
import io.stargate.sgv2.jsonapi.service.reranking.configuration.RerankingProvidersConfigImpl.RerankingProviderConfigImpl.AuthenticationConfigImpl;
import io.stargate.sgv2.jsonapi.service.reranking.operation.RerankingProviderFactory;
import io.stargate.sgv2.jsonapi.service.schema.*;
import io.stargate.sgv2.jsonapi.service.schema.collections.CollectionIndexingConfig;
import io.stargate.sgv2.jsonapi.service.schema.collections.CollectionLexicalDefSchemaFactory;
import io.stargate.sgv2.jsonapi.service.schema.collections.CollectionRerankDef;
import io.stargate.sgv2.jsonapi.service.schema.collections.CollectionRerankDefSchemaFactory;
import io.stargate.sgv2.jsonapi.service.schema.collections.CollectionSchemaObject;
import io.stargate.sgv2.jsonapi.service.schema.collections.IdConfig;
import io.stargate.sgv2.jsonapi.service.schema.tables.TableSchemaObject;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.apache.commons.lang3.RandomStringUtils;
import org.apache.commons.text.StringSubstitutor;

/**
 * Re-usable values for tests.
 *
 * <p>Quick Guide:
 *
 * <ul>
 *   <li>Use the *_NAME when needed, but prefer the *_IDENTIFIER and the *_SCHEMA_OBJECT we create
 *       here
 *   <li>Use the context functions to make command or request context as needed.
 * </ul>
 *
 * <p>This must be an instance so that quarkus can set up the environment, we need this because of
 * the use of their config library
 */
public class TestConstants {

  public final String APP_NAME;
  public final DatabaseType DATABASE_TYPE;
  public final TenantFactory SINGLETON_TENANT_FACTORY;

  // ============================================================
  // Names
  // ============================================================

  /**
   * A unique identifier for the test run, append to names to ensure uniqueness and stable ID for
   * the test class instance.
   */
  public final String CORRELATION_ID;

  public final String COMMAND_NAME;
  public final String KEYSPACE_NAME;
  public final String COLLECTION_NAME;
  public final String TABLE_NAME;

  /** Raw SLA user agent, Use {@link #SLA_USER_AGENT} */
  public final String SLA_USER_AGENT_NAME = "Datastax-SLA-Checker";

  // ============================================================
  // Identifiers and Request Context
  // ============================================================

  /** An astra database type TENANT used for test */
  public final Tenant TENANT;

  /** A database identifier for the test */
  public final SchemaObjectIdentifier DATABASE_IDENTIFIER;

  /** A keyspace identifier for the test */
  public final SchemaObjectIdentifier KEYSPACE_IDENTIFIER;

  /** A collection identifier for the test */
  public final SchemaObjectIdentifier COLLECTION_IDENTIFIER;

  /** A table identifier for the test */
  public final SchemaObjectIdentifier TABLE_IDENTIFIER;

  /** A cassandra database type TENANT used for test */
  public final Tenant CASSANDRA_TENANT;

  public final String AUTH_TOKEN;

  /** A non SLA user agent for the test run */
  public final UserAgent USER_AGENT;

  /** the DS SLA USer Agent */
  public final UserAgent SLA_USER_AGENT;

  /** Embedding credentials */
  public final EmbeddingCredentials EMBEDDING_CREDENTIALS;

  /**
   * Collection Schema to use if all information missing: Vector not configured, no Lexical enabled
   */
  public final CollectionSchemaObject MISSING_COLLECTION;

  public final ApiFeatures API_FEATURES = ApiFeatures.empty();

  // ============================================================
  // Schema Objects
  // ============================================================

  /** The reranking model of the collection schema objects that have reranking enabled. */
  public static final String RERANK_MODEL = "nvidia/llama-3.2-nv-rerankqa-1b-v2";

  public final CollectionSchemaObject COLLECTION_SCHEMA_OBJECT;
  public final CollectionSchemaObject COLLECTION_SCHEMA_OBJECT_LEGACY;
  public final CollectionSchemaObject VECTOR_COLLECTION_SCHEMA_OBJECT;
  public final CollectionSchemaObject VECTORIZE_RERANK_COLLECTION_SCHEMA_OBJECT;
  public final CollectionSchemaObject VECTORIZE_LEXICAL_RERANK_COLLECTION_SCHEMA_OBJECT;
  public final CollectionSchemaObject VECTOR_LEXICAL_RERANK_COLLECTION_SCHEMA_OBJECT;

  /** Rerank and lexical, no vector, indexes only the <code>age</code> field. */
  public final CollectionSchemaObject AGE_INDEXED_RERANK_COLLECTION_SCHEMA_OBJECT;

  public final TableSchemaObject TABLE_SCHEMA_OBJECT;
  public final KeyspaceSchemaObject KEYSPACE_SCHEMA_OBJECT;
  public final DatabaseSchemaObject DATABASE_SCHEMA_OBJECT;

  public TestConstants() {
    // ============================================================
    // Names
    // NOTE: follow the `\w` regex to ensure that the names are valid for
    // collection names and cql identifiers
    // ============================================================
    CORRELATION_ID = "test_id_" + RandomStringUtils.insecure().nextAlphanumeric(16);

    COMMAND_NAME = "command_" + CORRELATION_ID;
    KEYSPACE_NAME = "keyspace_" + CORRELATION_ID;
    var keyspaceCqlIdentifier = cqlIdentifierFromUserInput(KEYSPACE_NAME);
    COLLECTION_NAME = "collection_" + CORRELATION_ID;
    var collectionCqlIdentifier = cqlIdentifierFromUserInput(COLLECTION_NAME);
    TABLE_NAME = "table_" + CORRELATION_ID;
    var tableCqlIdentifier = cqlIdentifierFromUserInput(TABLE_NAME);

    APP_NAME = "Stargate DATA API -" + CORRELATION_ID;

    // ============================================================
    // Request Context
    // ============================================================

    DATABASE_TYPE = DatabaseType.ASTRA;
    var tenantId = "tenant-" + CORRELATION_ID;
    TenantFactory.reset();
    TenantFactory.initialize(DATABASE_TYPE);
    TENANT = TenantFactory.instance().create(tenantId);

    SINGLETON_TENANT_FACTORY = TenantFactory.instance();

    // will be defaulted to SINGLE-TENANT, so passing null as tenantId
    CASSANDRA_TENANT = Tenant.create(DatabaseType.CASSANDRA, null);

    AUTH_TOKEN = "auth-token-" + CORRELATION_ID;

    var userAgentString = "user-agent/" + CORRELATION_ID;
    USER_AGENT = new UserAgent(userAgentString);

    var slaUserAgentString = SLA_USER_AGENT_NAME + "/" + CORRELATION_ID;
    SLA_USER_AGENT = new UserAgent(slaUserAgentString);

    EMBEDDING_CREDENTIALS =
        new EmbeddingCredentials(
            TENANT,
            Optional.of("test-api-key"),
            Optional.empty(),
            Optional.empty(),
            Optional.empty());

    // ============================================================
    // Schema Objects
    // ============================================================

    DATABASE_IDENTIFIER = SchemaObjectIdentifier.forDatabase(TENANT);
    KEYSPACE_IDENTIFIER = SchemaObjectIdentifier.forKeyspace(TENANT, keyspaceCqlIdentifier);
    COLLECTION_IDENTIFIER =
        SchemaObjectIdentifier.forCollection(
            TENANT, keyspaceCqlIdentifier, collectionCqlIdentifier);
    TABLE_IDENTIFIER =
        SchemaObjectIdentifier.forTable(TENANT, keyspaceCqlIdentifier, tableCqlIdentifier);

    COLLECTION_SCHEMA_OBJECT =
        new CollectionSchemaObject(
            COLLECTION_IDENTIFIER,
            IdConfig.defaultIdConfig(),
            VectorConfig.NOT_ENABLED_CONFIG,
            null,
            CollectionLexicalDefSchemaFactory.FOR_TESTING_ENABLED.currentVersion(null),
            // Use default reranking config - hardcode the value to avoid reading config
            CollectionRerankDefSchemaFactory.FOR_TESTING_ENABLED.currentVersion(
                new CollectionRerankDef(
                    true,
                    new CollectionRerankDef.RerankServiceDef("nvidia", RERANK_MODEL, null, null))));

    // Schema object for testing with legacy (pre-lexical-config) defaults
    COLLECTION_SCHEMA_OBJECT_LEGACY =
        new CollectionSchemaObject(
            COLLECTION_IDENTIFIER,
            IdConfig.defaultIdConfig(),
            VectorConfig.NOT_ENABLED_CONFIG,
            null,
            CollectionLexicalDefSchemaFactory.FOR_TESTING_DISABLED.currentVersion(null),
            CollectionRerankDefSchemaFactory.FOR_TESTING_DISABLED.currentVersion(null));

    VECTOR_COLLECTION_SCHEMA_OBJECT =
        new CollectionSchemaObject(
            COLLECTION_IDENTIFIER,
            IdConfig.defaultIdConfig(),
            VectorConfig.fromColumnDefinitions(
                List.of(
                    new VectorColumnDefinition(
                        DocumentConstants.Fields.VECTOR_EMBEDDING_TEXT_FIELD,
                        -1,
                        SimilarityFunction.COSINE,
                        EmbeddingSourceModel.OTHER,
                        null))),
            null,
            CollectionLexicalDefSchemaFactory.FOR_TESTING_DISABLED.currentVersion(null),
            CollectionRerankDefSchemaFactory.FOR_TESTING_DISABLED.currentVersion(null));

    // No Lexical
    VECTORIZE_RERANK_COLLECTION_SCHEMA_OBJECT =
        new CollectionSchemaObject(
            COLLECTION_IDENTIFIER,
            IdConfig.defaultIdConfig(),
            VectorConfig.fromColumnDefinitions(
                List.of(
                    new VectorColumnDefinition(
                        DocumentConstants.Fields.VECTOR_EMBEDDING_TEXT_FIELD,
                        -1,
                        SimilarityFunction.COSINE,
                        EmbeddingSourceModel.OTHER,
                        new VectorizeDefinition("custom", "custom", null, null)))),
            null,
            CollectionLexicalDefSchemaFactory.FOR_TESTING_DISABLED.currentVersion(null),
            CollectionRerankDefSchemaFactory.FOR_TESTING_ENABLED.currentVersion(
                new CollectionRerankDef(
                    true,
                    new CollectionRerankDef.RerankServiceDef("nvidia", RERANK_MODEL, null, null))));

    // Same as VECTORIZE_RERANK_COLLECTION_SCHEMA_OBJECT, but with a lexical index
    VECTORIZE_LEXICAL_RERANK_COLLECTION_SCHEMA_OBJECT =
        new CollectionSchemaObject(
            COLLECTION_IDENTIFIER,
            IdConfig.defaultIdConfig(),
            VectorConfig.fromColumnDefinitions(
                List.of(
                    new VectorColumnDefinition(
                        DocumentConstants.Fields.VECTOR_EMBEDDING_TEXT_FIELD,
                        -1,
                        SimilarityFunction.COSINE,
                        EmbeddingSourceModel.OTHER,
                        new VectorizeDefinition("custom", "custom", null, null)))),
            null,
            CollectionLexicalDefSchemaFactory.FOR_TESTING_ENABLED.currentVersion(null),
            CollectionRerankDefSchemaFactory.FOR_TESTING_ENABLED.currentVersion(
                new CollectionRerankDef(
                    true,
                    new CollectionRerankDef.RerankServiceDef("nvidia", RERANK_MODEL, null, null))));

    VECTOR_LEXICAL_RERANK_COLLECTION_SCHEMA_OBJECT =
        new CollectionSchemaObject(
            COLLECTION_IDENTIFIER,
            IdConfig.defaultIdConfig(),
            VectorConfig.fromColumnDefinitions(
                List.of(
                    new VectorColumnDefinition(
                        DocumentConstants.Fields.VECTOR_EMBEDDING_TEXT_FIELD,
                        -1,
                        SimilarityFunction.COSINE,
                        EmbeddingSourceModel.OTHER,
                        null))),
            null,
            CollectionLexicalDefSchemaFactory.FOR_TESTING_ENABLED.currentVersion(null),
            CollectionRerankDefSchemaFactory.FOR_TESTING_ENABLED.currentVersion(
                new CollectionRerankDef(
                    true,
                    new CollectionRerankDef.RerankServiceDef("nvidia", RERANK_MODEL, null, null))));

    // Same as COLLECTION_SCHEMA_OBJECT, but only the age field is indexed
    // NOTE: the allowed set must be mutable, the indexing projector adds _id to it
    AGE_INDEXED_RERANK_COLLECTION_SCHEMA_OBJECT =
        new CollectionSchemaObject(
            COLLECTION_IDENTIFIER,
            IdConfig.defaultIdConfig(),
            VectorConfig.NOT_ENABLED_CONFIG,
            new CollectionIndexingConfig(new HashSet<>(Set.of("age")), null),
            CollectionLexicalDefSchemaFactory.FOR_TESTING_ENABLED.currentVersion(null),
            CollectionRerankDefSchemaFactory.FOR_TESTING_ENABLED.currentVersion(
                new CollectionRerankDef(
                    true,
                    new CollectionRerankDef.RerankServiceDef("nvidia", RERANK_MODEL, null, null))));

    TABLE_SCHEMA_OBJECT = new TableSchemaObject(TABLE_IDENTIFIER);

    KEYSPACE_SCHEMA_OBJECT = new KeyspaceSchemaObject(KEYSPACE_IDENTIFIER);
    DATABASE_SCHEMA_OBJECT = new DatabaseSchemaObject(TENANT);

    MISSING_COLLECTION =
        new CollectionSchemaObject(
            COLLECTION_IDENTIFIER,
            IdConfig.defaultIdConfig(),
            VectorConfig.NOT_ENABLED_CONFIG,
            null,
            CollectionLexicalDefSchemaFactory.FOR_TESTING_ENABLED.currentVersion(null),
            CollectionRerankDefSchemaFactory.FOR_TESTING_ENABLED.currentVersion(null));
  }

  // =============================================================
  // Functions for working with RequestContext and  CommandContext
  // =============================================================

  public CommandContext<CollectionSchemaObject> collectionContext() {
    return collectionContext(COMMAND_NAME, COLLECTION_SCHEMA_OBJECT, null, null);
  }

  public CommandContext<CollectionSchemaObject> collectionContext(
      CommandName commandName, CollectionSchemaObject schema) {
    return collectionContext(commandName.getApiName(), schema, null, null);
  }

  /**
   * A collection context that reads its config from <code>commandConfig</code>, so a test can give
   * it config without starting Quarkus.
   */
  public CommandContext<CollectionSchemaObject> collectionContext(
      CommandName commandName, CollectionSchemaObject schema, CommandConfig commandConfig) {
    return collectionContext(commandName.getApiName(), schema, null, null, commandConfig, null);
  }

  /**
   * A collection context that records metrics in <code>meterRegistry</code>, for a test that runs
   * code that records metrics, such as a reranking task that calls its provider.
   */
  public CommandContext<CollectionSchemaObject> collectionContext(
      CommandName commandName, CollectionSchemaObject schema, MeterRegistry meterRegistry) {
    return collectionContext(
        commandName.getApiName(), schema, null, null, new CommandConfig(), meterRegistry);
  }

  public CommandContext<CollectionSchemaObject> collectionContext(
      String commandName,
      CollectionSchemaObject schema,
      JsonProcessingMetricsReporter metricsReporter,
      EmbeddingProvider embeddingProvider) {
    return collectionContext(
        commandName, schema, metricsReporter, embeddingProvider, new CommandConfig(), null);
  }

  private CommandContext<CollectionSchemaObject> collectionContext(
      String commandName,
      CollectionSchemaObject schema,
      JsonProcessingMetricsReporter metricsReporter,
      EmbeddingProvider embeddingProvider,
      CommandConfig commandConfig,
      MeterRegistry meterRegistry) {

    // Build the no-op Billing before opening a new stubbing chain — Mockito treats nested
    // when()/thenReturn() calls as unfinished stubbing.
    var noOpBilling = noOpBilling();
    var requestContext = mock(RequestContext.class);
    when(requestContext.tenant()).thenReturn(TENANT);
    when(requestContext.authToken()).thenReturn(AUTH_TOKEN);
    when(requestContext.getEmbeddingCredentials()).thenReturn(EMBEDDING_CREDENTIALS);
    when(requestContext.apiFeatures()).thenReturn(API_FEATURES);
    when(requestContext.billing()).thenReturn(noOpBilling);

    var embeddingCredentials = mock(EmbeddingCredentials.class);
    when(embeddingCredentials.tenant()).thenReturn(TENANT);
    when(embeddingCredentials.apiKey()).thenReturn(Optional.of("test-apiKey"));
    when(embeddingCredentials.accessId()).thenReturn(Optional.of("test-accessId"));
    when(embeddingCredentials.secretId()).thenReturn(Optional.of("test-secretId"));

    return CommandContext.builderSupplier()
        .withJsonProcessingMetricsReporter(
            metricsReporter == null ? mock(JsonProcessingMetricsReporter.class) : metricsReporter)
        .withCqlSessionCache(mock(CQLSessionCache.class))
        .withCommandConfig(commandConfig)
        .withEmbeddingProviderFactory(mock(EmbeddingProviderFactory.class))
        .withRerankingProviderFactory(mock(RerankingProviderFactory.class))
        .withMeterRegistry(meterRegistry == null ? mock(MeterRegistry.class) : meterRegistry)
        .getBuilder(schema)
        .withEmbeddingProvider(embeddingProvider)
        .withCommandName(commandName)
        .withRequestContext(requestContext)
        .build();
  }

  public CommandContext<KeyspaceSchemaObject> keyspaceContext() {
    return keyspaceContext(
        COMMAND_NAME, KEYSPACE_SCHEMA_OBJECT, mock(JsonProcessingMetricsReporter.class));
  }

  public RequestContext requestContext() {
    return new RequestContext(TENANT, AUTH_TOKEN, USER_AGENT);
  }

  /**
   * Shared NO-OP {@link Billing} for tests that mock the {@link RequestContext} and need {@code
   * requestContext.billing()} to return a usable no-op rather than null. Backed by {@link
   * Billing#NO_OP} so tests don't have to mock {@link BillingConfig}.
   */
  public static Billing noOpBilling() {
    return Billing.NO_OP;
  }

  public CommandContext<KeyspaceSchemaObject> keyspaceContext(
      String commandName,
      KeyspaceSchemaObject schema,
      JsonProcessingMetricsReporter metricsReporter) {

    return CommandContext.builderSupplier()
        .withJsonProcessingMetricsReporter(
            metricsReporter == null ? mock(JsonProcessingMetricsReporter.class) : metricsReporter)
        .withCqlSessionCache(mock(CQLSessionCache.class))
        .withCommandConfig(new CommandConfig())
        .withEmbeddingProviderFactory(mock(EmbeddingProviderFactory.class))
        .withRerankingProviderFactory(mock(RerankingProviderFactory.class))
        .withMeterRegistry(mock(MeterRegistry.class))
        .getBuilder(schema)
        .withCommandName(commandName)
        .withRequestContext(requestContext())
        .build();
  }

  public CommandContext<DatabaseSchemaObject> databaseContext() {
    return CommandContext.builderSupplier()
        .withJsonProcessingMetricsReporter(mock(JsonProcessingMetricsReporter.class))
        .withCqlSessionCache(mock(CQLSessionCache.class))
        .withCommandConfig(new CommandConfig())
        .withEmbeddingProviderFactory(mock(EmbeddingProviderFactory.class))
        .withRerankingProviderFactory(mock(RerankingProviderFactory.class))
        .withMeterRegistry(mock(MeterRegistry.class))
        .getBuilder(DATABASE_SCHEMA_OBJECT)
        .withCommandName(COMMAND_NAME)
        .withRequestContext(requestContext())
        .build();
  }

  // ====================================================
  // Reranking providers config
  // ====================================================

  /**
   * A reranking providers config with one provider, built from the real config classes so that the
   * rerank service of a collection, or a command override, is validated the same way as in
   * production. A mocked config has no providers and rejects every override.
   *
   * <p>The provider supports the NONE authentication, the same as "nvidia" in production.
   *
   * @param providerName Name of the provider, the collection schema objects use "nvidia".
   * @param enabled If the provider is enabled.
   * @param models The models of the provider, see {@link #rerankingModelConfig(String,
   *     ApiModelSupport.SupportStatus)}.
   */
  public static RerankingProvidersConfig rerankingProvidersConfig(
      String providerName,
      boolean enabled,
      RerankingProvidersConfig.RerankingProviderConfig.ModelConfig... models) {
    return rerankingProvidersConfig(
        providerName,
        enabled,
        Map.of(AuthenticationType.NONE, new AuthenticationConfigImpl(true, List.of())),
        models);
  }

  /**
   * Same as {@link #rerankingProvidersConfig(String, boolean,
   * RerankingProvidersConfig.RerankingProviderConfig.ModelConfig...)}, for a provider with other
   * authentication types.
   */
  public static RerankingProvidersConfig rerankingProvidersConfig(
      String providerName,
      boolean enabled,
      Map<AuthenticationType, AuthenticationConfig> supportedAuthentications,
      RerankingProvidersConfig.RerankingProviderConfig.ModelConfig... models) {
    return new RerankingProvidersConfigImpl(
        Map.of(
            providerName,
            new RerankingProvidersConfigImpl.RerankingProviderConfigImpl(
                false, providerName, enabled, supportedAuthentications, List.of(models))));
  }

  /**
   * A reranking model with the given support status. The URL and request properties are fixed
   * values, the tests that use this config do not call the model.
   */
  public static RerankingProvidersConfig.RerankingProviderConfig.ModelConfig rerankingModelConfig(
      String name, ApiModelSupport.SupportStatus status) {
    return new RerankingProvidersConfigImpl.RerankingProviderConfigImpl.ModelConfigImpl(
        name,
        new ApiModelSupport.ApiModelSupportImpl(status, Optional.empty()),
        false,
        "https://example.com/rerank",
        new RerankingProvidersConfigImpl.RerankingProviderConfigImpl.ModelConfigImpl
            .RequestPropertiesImpl(3, 10, 100, 100, 0.5, 10));
  }

  // ====================================================
  // Functions for doing formatting with the names
  // ====================================================

  private StringSubstitutor createSubstitutor(Map<String, String> allValues) {

    // set so IllegalArgumentException thrown if template var missing a value
    // Disable substitution in values so user-provided strings containing "${...}" are not
    // interpreted as template variables (see data-api#2401)
    return new StringSubstitutor(allValues)
        .setEnableUndefinedVariableException(true)
        .setDisableSubstitutionInValues(true);
  }

  /** See {@link #cqlNamesSubstitutor()} for more details */
  public String subsCqlNames(String template) {
    return cqlNamesSubstitutor().replace(template);
  }

  /**
   * Use this when you are formatting into CQL strings because it will use the same process to
   * create the CQL identifiers as our code dose, in terms of how double quotes are used
   */
  public StringSubstitutor cqlNamesSubstitutor() {
    var allValues =
        Map.of(
            "keyspace", cqlIdentifierToCQL(KEYSPACE_IDENTIFIER.keyspace()),
            "collection", cqlIdentifierToCQL(COLLECTION_IDENTIFIER.table()),
            "table", cqlIdentifierToCQL(TABLE_IDENTIFIER.table()));
    return createSubstitutor(allValues);
  }

  /** See {@link #rawNamesSubstitutor()} for more details */
  public String subsRawNames(String template) {
    return rawNamesSubstitutor().replace(template);
  }

  /**
   * Use this when you want the raw names for things like JSON commands, thi uses the string names
   * before they are put into CQLIdentifiers.
   */
  public StringSubstitutor rawNamesSubstitutor() {
    var allValues =
        Map.of(
            "keyspace", KEYSPACE_NAME,
            "collection", COLLECTION_NAME,
            "table", TABLE_NAME);
    return createSubstitutor(allValues);
  }
}
