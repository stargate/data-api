package io.stargate.sgv2.jsonapi.api.v1.mcp;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.datastax.oss.driver.api.core.metadata.schema.ColumnMetadata;
import com.datastax.oss.driver.api.core.metadata.schema.TableMetadata;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.MeterRegistry;
import io.quarkiverse.mcp.server.ToolResponse;
import io.quarkus.security.identity.SecurityIdentity;
import io.smallrye.mutiny.Uni;
import io.stargate.sgv2.jsonapi.ConfigPreLoader;
import io.stargate.sgv2.jsonapi.TestConstants;
import io.stargate.sgv2.jsonapi.api.model.command.CollectionCommand;
import io.stargate.sgv2.jsonapi.api.model.command.CommandConfig;
import io.stargate.sgv2.jsonapi.api.model.command.CommandContext;
import io.stargate.sgv2.jsonapi.api.model.command.CommandName;
import io.stargate.sgv2.jsonapi.api.model.command.CommandResult;
import io.stargate.sgv2.jsonapi.api.model.command.KeyspaceCommand;
import io.stargate.sgv2.jsonapi.api.model.command.impl.CreateKeyspaceCommand;
import io.stargate.sgv2.jsonapi.api.model.command.tracing.RequestTracing;
import io.stargate.sgv2.jsonapi.api.request.EmbeddingCredentialsResolver;
import io.stargate.sgv2.jsonapi.api.request.RequestContext;
import io.stargate.sgv2.jsonapi.api.request.tenant.RequestTenantResolver;
import io.stargate.sgv2.jsonapi.api.request.token.PrincipalTokenResolver;
import io.stargate.sgv2.jsonapi.api.security.McpOAuthMetadata;
import io.stargate.sgv2.jsonapi.config.feature.ApiFeature;
import io.stargate.sgv2.jsonapi.config.feature.ApiFeatures;
import io.stargate.sgv2.jsonapi.config.feature.FeaturesConfig;
import io.stargate.sgv2.jsonapi.exception.APISecurityException;
import io.stargate.sgv2.jsonapi.metrics.JsonProcessingMetricsReporter;
import io.stargate.sgv2.jsonapi.service.cqldriver.CQLSessionCache;
import io.stargate.sgv2.jsonapi.service.cqldriver.CqlSessionCacheSupplier;
import io.stargate.sgv2.jsonapi.service.embedding.operation.EmbeddingProviderFactory;
import io.stargate.sgv2.jsonapi.service.processor.MeteredCommandProcessor;
import io.stargate.sgv2.jsonapi.service.reranking.operation.RerankingProviderFactory;
import io.stargate.sgv2.jsonapi.service.schema.SchemaObjectCache;
import io.stargate.sgv2.jsonapi.service.schema.SchemaObjectCacheSupplier;
import io.stargate.sgv2.jsonapi.service.schema.collections.CollectionSchemaObject;
import io.stargate.sgv2.jsonapi.service.schema.tables.TableSchemaObject;
import io.vertx.core.MultiMap;
import io.vertx.core.http.HttpServerRequest;
import io.vertx.core.http.HttpServerResponse;
import io.vertx.ext.web.RoutingContext;
import jakarta.enterprise.inject.Instance;
import jakarta.validation.Validator;
import java.security.Principal;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.TimeUnit;
import org.eclipse.microprofile.jwt.JsonWebToken;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;

/**
 * Tests for the command context of an MCP tool call. Each call gets one context, and that context
 * is closed once however the call ends.
 */
class McpResourceTest {

  private static final TestConstants TEST_CONSTANTS = new TestConstants();
  private static final Duration TIMEOUT = Duration.ofSeconds(5);
  private static final CommandResult OK =
      CommandResult.statusOnlyBuilder(RequestTracing.NO_OP).build();

  private final MeteredCommandProcessor commandProcessor = mock(MeteredCommandProcessor.class);
  private final SchemaObjectCache schemaObjectCache = mock(SchemaObjectCache.class);
  private final KeyspaceCommand command = keyspaceCommand();
  private final CommandContext<CollectionSchemaObject> context = commandContext();

  @Test
  void closesContextOnSuccess() throws Exception {
    when(commandProcessor.processCommand(context, command)).thenReturn(Uni.createFrom().item(OK));

    assertThat(callTool().isError()).isFalse();
    verify(context).close();
  }

  @Test
  void closesContextOnFailure() throws Exception {
    when(commandProcessor.processCommand(context, command))
        .thenReturn(Uni.createFrom().failure(new RuntimeException("processor failed")));

    assertThatThrownBy(this::callTool).hasMessage("processor failed");
    verify(context).close();
  }

  @Test
  void closesContextWhenProcessorThrows() throws Exception {
    // The processor throws before it returns a Uni.
    var failure = new IllegalStateException("processor failed");
    when(commandProcessor.processCommand(context, command)).thenThrow(failure);

    assertThatThrownBy(this::callTool).isSameAs(failure);
    verify(context).close();
  }

  @Test
  void closesContextWhenFeatureCheckThrows() throws Exception {
    // An unparseable flag value makes the feature check itself throw.
    when(context.apiFeatures())
        .thenReturn(ApiFeatures.fromConfigAndRequest(Map.of(ApiFeature.MCP, "invalid"), null));

    assertThatThrownBy(this::callTool).isInstanceOf(IllegalArgumentException.class);
    verifyNoInteractions(commandProcessor);
    verify(context).close();
  }

  @Test
  void closesContextWhenFeatureDisabled() throws Exception {
    when(context.apiFeatures()).thenReturn(ApiFeatures.empty());

    assertThat(callTool().isError()).isTrue();
    verifyNoInteractions(commandProcessor);
    verify(context).close();
  }

  @Test
  void closesContextOnCancellation() throws Exception {
    // A Uni that never emits keeps the call open until the client cancels it.
    when(commandProcessor.processCommand(context, command)).thenReturn(Uni.createFrom().nothing());

    mcpResource()
        .processCommand(() -> Uni.createFrom().item(context), command)
        .subscribe()
        .with(response -> {}, failure -> {})
        .cancel();

    verify(context).close();
  }

  @Test
  void cancelingOneOfTwoSubscriptionsDoesNotCloseOrReplaceTheOther() throws Exception {
    var canceledContext = commandContext();
    var survivingContext = commandContext();
    var canceledResult = new CompletableFuture<CommandResult>();
    var survivingResult = new CompletableFuture<CommandResult>();
    when(commandProcessor.processCommand(canceledContext, command))
        .thenReturn(Uni.createFrom().completionStage(canceledResult));
    when(commandProcessor.processCommand(survivingContext, command))
        .thenReturn(Uni.createFrom().completionStage(survivingResult));
    var resource = mcpResource();
    var canceledResponse = new CompletableFuture<ToolResponse>();
    var canceledSubscription =
        resource
            .processCommand(() -> Uni.createFrom().item(canceledContext), command)
            .subscribe()
            .with(canceledResponse::complete, canceledResponse::completeExceptionally);
    var survivingResponse =
        resource
            .processCommand(() -> Uni.createFrom().item(survivingContext), command)
            .subscribeAsCompletionStage();

    verify(commandProcessor).processCommand(canceledContext, command);
    verify(commandProcessor).processCommand(survivingContext, command);
    verify(canceledContext, never()).close();
    verify(survivingContext, never()).close();

    canceledSubscription.cancel();

    verify(canceledContext).close();
    verify(survivingContext, never()).close();
    assertThat(canceledResponse).isNotDone();
    assertThat(survivingResponse).isNotDone();

    survivingResult.complete(OK);

    assertThat(survivingResponse.get(5, TimeUnit.SECONDS).isError()).isFalse();
    assertThat(canceledResponse).isNotDone();
    verify(canceledContext).close();
    verify(survivingContext).close();
  }

  @Test
  void closeFailureDoesNotReplaceResult() throws Exception {
    doThrow(new Exception("close failed")).when(context).close();
    when(commandProcessor.processCommand(context, command)).thenReturn(Uni.createFrom().item(OK));

    assertThat(callTool().isError()).isFalse();
    verify(context).close();
  }

  @Test
  void closeFailureDoesNotReplaceError() throws Exception {
    doThrow(new Exception("close failed")).when(context).close();
    when(commandProcessor.processCommand(context, command))
        .thenReturn(Uni.createFrom().failure(new RuntimeException("processor failed")));

    assertThatThrownBy(this::callTool).hasMessage("processor failed");
    verify(context).close();
  }

  @Test
  void keyspaceContextUsesOneRequestContext() {
    // The schema lookup and the command context share one request, so the call keeps one
    // request ID from start to finish.
    var lookupRequest = ArgumentCaptor.forClass(RequestContext.class);
    when(schemaObjectCache.getKeyspace(lookupRequest.capture(), any(), any(), eq(true)))
        .thenReturn(Uni.createFrom().item(TEST_CONSTANTS.KEYSPACE_SCHEMA_OBJECT));

    var keyspaceContext =
        mcpResource()
            .buildKeyspaceContext(TEST_CONSTANTS.KEYSPACE_NAME, command)
            .await()
            .atMost(TIMEOUT);

    assertThat(keyspaceContext.requestContext()).isSameAs(lookupRequest.getValue());
  }

  @Test
  void runTableCommandReturnsCommandResultNotToolResponse() {
    var result = runTableCommand(true, false);

    assertThat(result.errors()).isEmpty();
    verify(commandProcessor).processCommand(any(), any());
  }

  @Test
  void runTableCommandReportsDisabledFeature() {
    var result = runTableCommand(false, false);

    assertThat(result.errors()).hasSize(1);
    assertThat(result.errors().get(0).errorCode()).isEqualTo("MCP_FEATURE_NOT_ENABLED");
    verifyNoInteractions(schemaObjectCache);
    verifyNoInteractions(commandProcessor);
  }

  @Test
  void runTableCommandReportsDisabledMemoryFeature() {
    // The request enables MCP but not MCP_MEMORY, so only the memory feature check fails.
    var result = runTableCommand(true, false, ApiFeature.MCP_MEMORY);

    assertThat(result.errors()).hasSize(1);
    assertThat(result.errors().get(0).errorCode()).isEqualTo("MCP_MEMORY_FEATURE_NOT_ENABLED");
    verifyNoInteractions(schemaObjectCache);
    verifyNoInteractions(commandProcessor);
  }

  @Test
  void runKeyspaceCommandReportsDisabledMemoryFeature() {
    var commandConfig = mock(CommandConfig.class);
    when(commandConfig.get(FeaturesConfig.class)).thenReturn(Map::of);
    try (MockedStatic<ConfigPreLoader> configPreLoader = mockStatic(ConfigPreLoader.class)) {
      configPreLoader.when(ConfigPreLoader::getPreLoadOrEmpty).thenReturn(commandConfig);

      // The request enables MCP but not MCP_MEMORY, so only the memory feature check fails.
      var result =
          mcpResource(true)
              .runKeyspaceCommand(
                  TEST_CONSTANTS.KEYSPACE_NAME, keyspaceCommand(), ApiFeature.MCP_MEMORY)
              .await()
              .atMost(TIMEOUT);

      assertThat(result.errors()).hasSize(1);
      assertThat(result.errors().get(0).errorCode()).isEqualTo("MCP_MEMORY_FEATURE_NOT_ENABLED");
      verifyNoInteractions(schemaObjectCache);
      verifyNoInteractions(commandProcessor);
    }
  }

  /** Keyspace creation is the one memory DDL outside a keyspace; it must meet the same gate. */
  @Test
  void runDatabaseCommandDoesNotCreateKeyspaceWithMemoryFeatureOff() {
    var commandConfig = mock(CommandConfig.class);
    when(commandConfig.get(FeaturesConfig.class)).thenReturn(Map::of);
    try (MockedStatic<ConfigPreLoader> configPreLoader = mockStatic(ConfigPreLoader.class)) {
      configPreLoader.when(ConfigPreLoader::getPreLoadOrEmpty).thenReturn(commandConfig);
      when(schemaObjectCache.getDatabase(any(), any(), any()))
          .thenReturn(Uni.createFrom().item(TEST_CONSTANTS.DATABASE_SCHEMA_OBJECT));

      // The request enables MCP but not MCP_MEMORY, so only the memory feature check fails.
      var result =
          mcpResource(true)
              .runDatabaseCommand(
                  new CreateKeyspaceCommand("mcp_supermemory", null), ApiFeature.MCP_MEMORY)
              .await()
              .atMost(TIMEOUT);

      assertThat(result.errors()).hasSize(1);
      assertThat(result.errors().get(0).errorCode()).isEqualTo("MCP_MEMORY_FEATURE_NOT_ENABLED");
      verifyNoInteractions(commandProcessor);
    }
  }

  @Test
  void unauthenticatedDatabaseErrorUnderBearerAuthGetsUnauthorizedAndTheChallenge() {
    var oauth = mock(McpOAuthMetadata.class);
    when(oauth.bearerEnabled()).thenReturn(true);
    var routingContext = routingContextWithMcpHeader(true);
    var response = mock(HttpServerResponse.class, RETURNS_SELF);
    when(routingContext.response()).thenReturn(response);
    when(oauth.challenge(routingContext)).thenReturn(Optional.of("Bearer resource_metadata=\"m\""));
    var jwt = mock(JsonWebToken.class);
    when(jwt.claim("scope")).thenReturn(Optional.of("astra:db:read"));
    when(jwt.getRawToken()).thenReturn("raw-jwt");

    var unauthenticated =
        CommandResult.statusOnlyBuilder(RequestTracing.NO_OP)
            .addThrowable(APISecurityException.Code.UNAUTHENTICATED_REQUEST.get())
            .build();
    var commandConfig = mock(CommandConfig.class);
    when(commandConfig.get(FeaturesConfig.class)).thenReturn(Map::of);
    try (MockedStatic<ConfigPreLoader> configPreLoader = mockStatic(ConfigPreLoader.class)) {
      configPreLoader.when(ConfigPreLoader::getPreLoadOrEmpty).thenReturn(commandConfig);
      var table = org.mockito.Mockito.spy(TEST_CONSTANTS.TABLE_SCHEMA_OBJECT);
      doReturn(io.stargate.sgv2.jsonapi.service.cqldriver.executor.VectorConfig.NOT_ENABLED_CONFIG)
          .when(table)
          .vectorConfig();
      doReturn(Uni.createFrom().item(table))
          .when(schemaObjectCache)
          .getTableBased(any(), any(), any(), eq(false));
      when(commandProcessor.processCommand(any(), any()))
          .thenReturn(Uni.createFrom().item(unauthenticated).emitOn(ForkJoinPool.commonPool()));
      var tableCommand = mock(CollectionCommand.class);
      when(tableCommand.commandName()).thenReturn(CommandName.FIND);

      assertThatThrownBy(
              () ->
                  mcpResource(oauth, routingContext, jwt)
                      .runTableCommand(
                          TEST_CONSTANTS.KEYSPACE_NAME,
                          TEST_CONSTANTS.COLLECTION_NAME,
                          tableCommand,
                          ApiFeature.MCP,
                          false,
                          Set.of())
                      .await()
                      .atMost(TIMEOUT))
          .isInstanceOf(io.quarkiverse.mcp.server.McpException.class);
    }

    verify(response).setStatusCode(401);
    verify(response).putHeader("WWW-Authenticate", "Bearer resource_metadata=\"m\"");
  }

  @Test
  void databaseRbacDenialLeavesTheResponseAlone() {
    var oauth = mock(McpOAuthMetadata.class);
    when(oauth.bearerEnabled()).thenReturn(true);
    var routingContext = routingContextWithMcpHeader(true);
    var response = mock(HttpServerResponse.class, RETURNS_SELF);
    when(routingContext.response()).thenReturn(response);
    var jwt = mock(JsonWebToken.class);
    when(jwt.claim("scope")).thenReturn(Optional.of("astra:db:read"));
    when(jwt.getRawToken()).thenReturn("raw-jwt");

    var commandConfig = mock(CommandConfig.class);
    when(commandConfig.get(FeaturesConfig.class)).thenReturn(Map::of);
    try (MockedStatic<ConfigPreLoader> configPreLoader = mockStatic(ConfigPreLoader.class)) {
      configPreLoader.when(ConfigPreLoader::getPreLoadOrEmpty).thenReturn(commandConfig);
      var table = org.mockito.Mockito.spy(TEST_CONSTANTS.TABLE_SCHEMA_OBJECT);
      doReturn(io.stargate.sgv2.jsonapi.service.cqldriver.executor.VectorConfig.NOT_ENABLED_CONFIG)
          .when(table)
          .vectorConfig();
      doReturn(Uni.createFrom().item(table))
          .when(schemaObjectCache)
          .getTableBased(any(), any(), any(), eq(false));
      when(commandProcessor.processCommand(any(), any()))
          .thenReturn(Uni.createFrom().item(denied()));
      var tableCommand = mock(CollectionCommand.class);
      when(tableCommand.commandName()).thenReturn(CommandName.FIND);

      var result =
          mcpResource(oauth, routingContext, jwt)
              .runTableCommand(
                  TEST_CONSTANTS.KEYSPACE_NAME,
                  TEST_CONSTANTS.COLLECTION_NAME,
                  tableCommand,
                  ApiFeature.MCP,
                  false,
                  Set.of())
              .await()
              .atMost(TIMEOUT);
      assertThat(result.errors()).hasSize(1);
      assertThat(result.errors().get(0).errorCode()).isEqualTo("UNAUTHORIZED_ACCESS");
    }

    verifyNoInteractions(response);
  }

  @Test
  void checkToolAccessReportsDisabledFeatureAndAuthDetailsDenial() {
    var commandConfig = mock(CommandConfig.class);
    when(commandConfig.get(FeaturesConfig.class)).thenReturn(Map::of);
    try (MockedStatic<ConfigPreLoader> configPreLoader = mockStatic(ConfigPreLoader.class)) {
      configPreLoader.when(ConfigPreLoader::getPreLoadOrEmpty).thenReturn(commandConfig);

      var disabled =
          mcpResource(true).checkToolAccess("ks1", ApiFeature.MCP_MEMORY, McpOAuthScope.READ);
      assertThat(disabled).isPresent();
      assertThat(disabled.get().code).isEqualTo("MCP_MEMORY_FEATURE_NOT_ENABLED");

      var oauth = mock(McpOAuthMetadata.class);
      when(oauth.bearerEnabled()).thenReturn(true);
      var routingContext = routingContextWithMcpHeader(true);
      var jwt = mock(JsonWebToken.class);
      var details =
          jakarta.json.Json.createReader(
                  new java.io.StringReader(
                      "[{\"type\":\"astra_database\",\"actions\":[\"read\"]}]"))
              .readArray();
      when(jwt.getClaim("astra_auth_details")).thenReturn(details);

      var denied =
          mcpResource(oauth, routingContext, jwt)
              .checkToolAccess("ks1", ApiFeature.MCP_MEMORY, McpOAuthScope.WRITE);
      assertThat(denied).isPresent();
      assertThat(denied.get().code).isEqualTo("TOKEN_AUTHORIZATION_DETAILS_DENIED");
      assertThat(denied.get().body).contains("action 'write'");
    }
  }

  @Test
  void runTableCommandRejectsTableMissingRequiredColumns() {
    var tableMetadata = mock(TableMetadata.class);
    Map<CqlIdentifier, ColumnMetadata> columns = new LinkedHashMap<>();
    columns.put(CqlIdentifier.fromInternal("id"), mock(ColumnMetadata.class));
    columns.put(CqlIdentifier.fromInternal("content_vector"), mock(ColumnMetadata.class));
    when(tableMetadata.getColumns()).thenReturn(columns);
    TableSchemaObject table = org.mockito.Mockito.spy(TEST_CONSTANTS.TABLE_SCHEMA_OBJECT);
    doReturn(tableMetadata).when(table).tableMetadata();
    doReturn(io.stargate.sgv2.jsonapi.service.cqldriver.executor.VectorConfig.NOT_ENABLED_CONFIG)
        .when(table)
        .vectorConfig();

    var result =
        runTableCommand(
            true,
            false,
            ApiFeature.MCP,
            table,
            Set.of("namespace", "memory_id", "content", "content_vector"));

    assertThat(result.errors()).hasSize(1);
    assertThat(result.errors().get(0).errorCode()).isEqualTo("MCP_MEMORY_TABLE_INCOMPATIBLE");
    assertThat(result.errors().get(0).message())
        .contains("Missing expected columns: content, memory_id, namespace.")
        .contains("Use a different keyspace");
    verifyNoInteractions(commandProcessor);
  }

  private static CommandResult denied() {
    return CommandResult.statusOnlyBuilder(RequestTracing.NO_OP)
        .addThrowable(
            APISecurityException.Code.UNAUTHORIZED_ACCESS.get("keyspace", "ks", "table", "t"))
        .build();
  }

  @Test
  void runTableCommandRejectsCollection() {
    var result =
        runTableCommand(true, false, ApiFeature.MCP, TEST_CONSTANTS.COLLECTION_SCHEMA_OBJECT);

    assertThat(result.errors()).hasSize(1);
    assertThat(result.errors().get(0).errorCode()).isEqualTo("MCP_MEMORY_TABLE_INCOMPATIBLE");
    assertThat(result.errors().get(0).message()).contains("It is a collection, not a table.");
    verifyNoInteractions(commandProcessor);
  }

  @Test
  void runTableCommandForwardsForceRefresh() {
    runTableCommand(true, true);

    verify(schemaObjectCache).getTableBased(any(), any(), any(), eq(true));
  }

  /**
   * Runs a table command through {@link McpResource#runTableCommand} with the MCP feature switched
   * on or off by the request header, and waits for the result.
   */
  private CommandResult runTableCommand(boolean mcpEnabled, boolean forceSchemaRefresh) {
    return runTableCommand(mcpEnabled, forceSchemaRefresh, ApiFeature.MCP);
  }

  private CommandResult runTableCommand(
      boolean mcpEnabled, boolean forceSchemaRefresh, ApiFeature requiredFeature) {
    // The test table has no table metadata, so give the spy the vector config a real table has.
    var table = org.mockito.Mockito.spy(TEST_CONSTANTS.TABLE_SCHEMA_OBJECT);
    doReturn(io.stargate.sgv2.jsonapi.service.cqldriver.executor.VectorConfig.NOT_ENABLED_CONFIG)
        .when(table)
        .vectorConfig();
    return runTableCommand(mcpEnabled, forceSchemaRefresh, requiredFeature, table);
  }

  private CommandResult runTableCommand(
      boolean mcpEnabled,
      boolean forceSchemaRefresh,
      ApiFeature requiredFeature,
      io.stargate.sgv2.jsonapi.service.schema.SchemaObject schemaObject) {
    return runTableCommand(mcpEnabled, forceSchemaRefresh, requiredFeature, schemaObject, Set.of());
  }

  private CommandResult runTableCommand(
      boolean mcpEnabled,
      boolean forceSchemaRefresh,
      ApiFeature requiredFeature,
      io.stargate.sgv2.jsonapi.service.schema.SchemaObject schemaObject,
      Set<String> requiredColumns) {
    var commandConfig = mock(CommandConfig.class);
    when(commandConfig.get(FeaturesConfig.class)).thenReturn(Map::of);
    try (MockedStatic<ConfigPreLoader> configPreLoader = mockStatic(ConfigPreLoader.class)) {
      configPreLoader.when(ConfigPreLoader::getPreLoadOrEmpty).thenReturn(commandConfig);
      doReturn(Uni.createFrom().item(schemaObject))
          .when(schemaObjectCache)
          .getTableBased(any(), any(), any(), eq(forceSchemaRefresh));
      when(commandProcessor.processCommand(any(), any())).thenReturn(Uni.createFrom().item(OK));
      var tableCommand = mock(CollectionCommand.class);
      when(tableCommand.commandName()).thenReturn(CommandName.FIND);

      return mcpResource(mcpEnabled)
          .runTableCommand(
              TEST_CONSTANTS.KEYSPACE_NAME,
              TEST_CONSTANTS.COLLECTION_NAME,
              tableCommand,
              requiredFeature,
              forceSchemaRefresh,
              requiredColumns)
          .await()
          .atMost(TIMEOUT);
    }
  }

  /** Runs one tool call with {@link #context} and {@link #command} and waits for the response. */
  private ToolResponse callTool() {
    return mcpResource()
        .processCommand(() -> Uni.createFrom().item(context), command)
        .await()
        .atMost(TIMEOUT);
  }

  private static KeyspaceCommand keyspaceCommand() {
    var command = mock(KeyspaceCommand.class);
    when(command.commandName()).thenReturn(CommandName.FIND_COLLECTIONS);
    return command;
  }

  @SuppressWarnings("unchecked")
  private static CommandContext<CollectionSchemaObject> commandContext() {
    CommandContext<CollectionSchemaObject> context = mock(CommandContext.class);
    when(context.apiFeatures())
        .thenReturn(ApiFeatures.fromConfigAndRequest(Map.of(ApiFeature.MCP, "true"), null));
    when(context.requestTracing()).thenReturn(RequestTracing.NO_OP);
    return context;
  }

  /** An {@link McpResource} with enough of an HTTP request to build a real request context. */
  private McpResource mcpResource() {
    return mcpResource(false);
  }

  /** As {@link #mcpResource()}, with the MCP feature header set on the request. */
  private McpResource mcpResource(boolean mcpEnabled) {
    return mcpResource(mock(McpOAuthMetadata.class), routingContextWithMcpHeader(mcpEnabled));
  }

  private RoutingContext routingContextWithMcpHeader(boolean mcpEnabled) {
    var headers = mock(MultiMap.class);
    when(headers.get(ApiFeature.MCP.httpHeaderName())).thenReturn(String.valueOf(mcpEnabled));
    var httpRequest = mock(HttpServerRequest.class);
    when(httpRequest.headers()).thenReturn(headers);
    var routingContext = mock(RoutingContext.class);
    when(routingContext.request()).thenReturn(httpRequest);
    return routingContext;
  }

  private McpResource mcpResource(McpOAuthMetadata oauthMetadata, RoutingContext routingContext) {
    var principal = mock(Principal.class);
    when(principal.getName()).thenReturn("test-token");
    return mcpResource(oauthMetadata, routingContext, principal);
  }

  private McpResource mcpResource(
      McpOAuthMetadata oauthMetadata, RoutingContext routingContext, Principal principal) {
    var securityIdentity = mock(SecurityIdentity.class);
    when(securityIdentity.getPrincipal()).thenReturn(principal);

    var tenantResolver = mock(RequestTenantResolver.class);
    when(tenantResolver.resolve(any(), any())).thenReturn(TEST_CONSTANTS.TENANT);

    var sessionCache = mock(CQLSessionCache.class);
    var sessionCacheSupplier = mock(CqlSessionCacheSupplier.class);
    when(sessionCacheSupplier.get()).thenReturn(sessionCache);
    var schemaCacheSupplier = mock(SchemaObjectCacheSupplier.class);
    when(schemaCacheSupplier.get()).thenReturn(schemaObjectCache);

    var embeddingResolver = mock(EmbeddingCredentialsResolver.class);
    when(embeddingResolver.resolveEmbeddingCredentials(any(), any()))
        .thenReturn(
            new io.stargate.sgv2.jsonapi.api.request.EmbeddingCredentials(
                TEST_CONSTANTS.TENANT,
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty()));

    return new McpResource(
        mock(ObjectMapper.class),
        mock(Validator.class),
        oauthMetadata,
        commandProcessor,
        mock(MeterRegistry.class),
        mock(JsonProcessingMetricsReporter.class),
        sessionCacheSupplier,
        mock(EmbeddingProviderFactory.class),
        mock(RerankingProviderFactory.class),
        schemaCacheSupplier,
        () -> routingContext,
        () -> securityIdentity,
        instanceOf(tenantResolver),
        instanceOf(new PrincipalTokenResolver()),
        instanceOf(embeddingResolver));
  }

  @SuppressWarnings("unchecked")
  private static <T> Instance<T> instanceOf(T value) {
    Instance<T> instance = mock(Instance.class);
    when(instance.get()).thenReturn(value);
    return instance;
  }
}
