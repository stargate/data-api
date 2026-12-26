package io.stargate.sgv2.jsonapi.api.v1.mcp;

import static io.stargate.sgv2.jsonapi.config.constants.DocumentConstants.Fields.VECTOR_EMBEDDING_TEXT_FIELD;
import static io.stargate.sgv2.jsonapi.util.CqlIdentifierUtil.cqlIdentifierFromUserInput;

import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.MeterRegistry;
import io.quarkiverse.mcp.server.Cancellation;
import io.quarkiverse.mcp.server.InputRequiredException;
import io.quarkiverse.mcp.server.JsonRpcErrorCodes;
import io.quarkiverse.mcp.server.McpException;
import io.quarkiverse.mcp.server.ToolResponse;
import io.quarkus.security.AuthenticationException;
import io.quarkus.security.identity.SecurityIdentity;
import io.smallrye.mutiny.Uni;
import io.stargate.sgv2.jsonapi.ConfigPreLoader;
import io.stargate.sgv2.jsonapi.api.model.command.*;
import io.stargate.sgv2.jsonapi.api.model.command.impl.CreateKeyspaceCommand;
import io.stargate.sgv2.jsonapi.api.model.command.impl.CreateNamespaceCommand;
import io.stargate.sgv2.jsonapi.api.model.command.impl.DropKeyspaceCommand;
import io.stargate.sgv2.jsonapi.api.model.command.impl.DropNamespaceCommand;
import io.stargate.sgv2.jsonapi.api.model.command.impl.FindKeyspacesCommand;
import io.stargate.sgv2.jsonapi.api.model.command.impl.FindNamespacesCommand;
import io.stargate.sgv2.jsonapi.api.model.command.tracing.RequestTracing;
import io.stargate.sgv2.jsonapi.api.request.EmbeddingCredentialsResolver;
import io.stargate.sgv2.jsonapi.api.request.RequestContext;
import io.stargate.sgv2.jsonapi.api.request.tenant.RequestTenantResolver;
import io.stargate.sgv2.jsonapi.api.request.token.RequestAuthTokenResolver;
import io.stargate.sgv2.jsonapi.api.security.McpOAuthMetadata;
import io.stargate.sgv2.jsonapi.config.feature.ApiFeature;
import io.stargate.sgv2.jsonapi.config.feature.ApiFeatures;
import io.stargate.sgv2.jsonapi.config.feature.FeaturesConfig;
import io.stargate.sgv2.jsonapi.exception.APIException;
import io.stargate.sgv2.jsonapi.exception.APISecurityException;
import io.stargate.sgv2.jsonapi.exception.SchemaException;
import io.stargate.sgv2.jsonapi.exception.ServerException;
import io.stargate.sgv2.jsonapi.exception.mappers.FrameworkExceptionMapper;
import io.stargate.sgv2.jsonapi.metrics.JsonProcessingMetricsReporter;
import io.stargate.sgv2.jsonapi.service.cqldriver.CqlSessionCacheSupplier;
import io.stargate.sgv2.jsonapi.service.cqldriver.executor.*;
import io.stargate.sgv2.jsonapi.service.embedding.operation.EmbeddingProvider;
import io.stargate.sgv2.jsonapi.service.embedding.operation.EmbeddingProviderFactory;
import io.stargate.sgv2.jsonapi.service.processor.MeteredCommandProcessor;
import io.stargate.sgv2.jsonapi.service.reranking.operation.RerankingProviderFactory;
import io.stargate.sgv2.jsonapi.service.schema.*;
import io.stargate.sgv2.jsonapi.service.schema.tables.TableSchemaObject;
import io.vertx.ext.web.RoutingContext;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import jakarta.inject.Provider;
import jakarta.validation.ConstraintViolationException;
import jakarta.validation.Validator;
import jakarta.ws.rs.WebApplicationException;
import jakarta.ws.rs.core.HttpHeaders;
import jakarta.ws.rs.core.Response;
import java.util.HashMap;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletionException;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import org.eclipse.microprofile.jwt.JsonWebToken;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Shared resources for MCP tool providers. Provides command context building and command execution
 * via the existing {@link MeteredCommandProcessor} pipeline.
 */
@ApplicationScoped
public class McpResource {

  private static final Logger LOGGER = LoggerFactory.getLogger(McpResource.class);

  private final ObjectMapper objectMapper;
  private final Validator validator;
  private final McpOAuthMetadata oauthMetadata;
  private final MeteredCommandProcessor meteredCommandProcessor;
  private final CommandContext.BuilderSupplier contextBuilderSupplier;
  private final EmbeddingProviderFactory embeddingProviderFactory;
  private final SchemaObjectCacheSupplier schemaObjectCacheSupplier;
  // Per-request dependencies for creating RequestContext in MCP (non-JAX-RS)
  // context
  private final Provider<RoutingContext> routingContextProvider;
  private final Provider<SecurityIdentity> securityIdentityProvider;
  private final Instance<RequestTenantResolver> tenantResolver;
  private final Instance<RequestAuthTokenResolver> tokenResolver;
  private final Instance<EmbeddingCredentialsResolver> embeddingCredentialsResolver;

  @Inject
  public McpResource(
      ObjectMapper objectMapper,
      Validator validator,
      McpOAuthMetadata oauthMetadata,
      MeteredCommandProcessor meteredCommandProcessor,
      MeterRegistry meterRegistry,
      JsonProcessingMetricsReporter jsonProcessingMetricsReporter,
      CqlSessionCacheSupplier sessionCacheSupplier,
      EmbeddingProviderFactory embeddingProviderFactory,
      RerankingProviderFactory rerankingProviderFactory,
      SchemaObjectCacheSupplier schemaObjectCacheSupplier,
      Provider<RoutingContext> routingContextProvider,
      Provider<SecurityIdentity> securityIdentityProvider,
      Instance<RequestTenantResolver> tenantResolver,
      Instance<RequestAuthTokenResolver> tokenResolver,
      Instance<EmbeddingCredentialsResolver> embeddingCredentialsResolver) {

    // TODO: these vars are needed to replicate what we do in GeneralResource,
    // KeyspaceResource, etc. We should refactor to avoid duplication later.
    this.objectMapper = objectMapper;
    this.validator = validator;
    this.oauthMetadata = oauthMetadata;
    this.meteredCommandProcessor = meteredCommandProcessor;
    this.embeddingProviderFactory = embeddingProviderFactory;
    this.schemaObjectCacheSupplier = schemaObjectCacheSupplier;

    this.routingContextProvider = routingContextProvider;
    this.securityIdentityProvider = securityIdentityProvider;
    this.tenantResolver = tenantResolver;
    this.tokenResolver = tokenResolver;
    this.embeddingCredentialsResolver = embeddingCredentialsResolver;

    this.contextBuilderSupplier =
        CommandContext.builderSupplier()
            .withJsonProcessingMetricsReporter(jsonProcessingMetricsReporter)
            .withCqlSessionCache(sessionCacheSupplier.get())
            .withCommandConfig(ConfigPreLoader.getPreLoadOrEmpty())
            .withEmbeddingProviderFactory(embeddingProviderFactory)
            .withRerankingProviderFactory(rerankingProviderFactory)
            .withMeterRegistry(meterRegistry);
  }

  /**
   * Build a CommandContext for database-level (general) commands. similar to {@link
   * io.stargate.sgv2.jsonapi.api.v1.GeneralResource}
   */
  public Uni<CommandContext<?>> buildDatabaseContext(GeneralCommand command) {
    return buildDatabaseContext(command, null);
  }

  private Uni<CommandContext<?>> buildDatabaseContext(
      GeneralCommand command, ApiFeature requiredFeature) {
    return Uni.createFrom()
        .deferred(
            () -> {
              var requestContext = createRequestContext();
              if (requiredFeature != null
                  && !requestContext.apiFeatures().isFeatureEnabled(requiredFeature)) {
                throw featureNotEnabled(requiredFeature);
              }
              var dbIdentifier = SchemaObjectIdentifier.forDatabase(requestContext.tenant());

              return schemaObjectCacheSupplier
                  .get()
                  .getDatabase(requestContext, dbIdentifier, requestContext.userAgent())
                  .map(
                      databaseSchemaObject ->
                          contextBuilderSupplier
                              .getBuilder(databaseSchemaObject)
                              .withCommandName(command.getClass().getSimpleName())
                              .withRequestContext(requestContext)
                              .build());
            });
  }

  /**
   * Build a CommandContext for keyspace-level (keyspace) commands. similar to {@link
   * io.stargate.sgv2.jsonapi.api.v1.KeyspaceResource}
   */
  public Uni<CommandContext<?>> buildKeyspaceContext(String keyspace, KeyspaceCommand command) {
    return buildKeyspaceContext(keyspace, command, null);
  }

  private Uni<CommandContext<?>> buildKeyspaceContext(
      String keyspace, KeyspaceCommand command, ApiFeature requiredFeature) {
    return Uni.createFrom()
        .deferred(
            () -> {
              var requestContext = createRequestContext();
              if (requiredFeature != null
                  && !requestContext.apiFeatures().isFeatureEnabled(requiredFeature)) {
                throw featureNotEnabled(requiredFeature);
              }
              var keyspaceIdentifier =
                  SchemaObjectIdentifier.forKeyspace(
                      requestContext.tenant(), cqlIdentifierFromUserInput(keyspace));

              // Force refresh on all keyspace commands because they are all DDL commands
              return schemaObjectCacheSupplier
                  .get()
                  .getKeyspace(requestContext, keyspaceIdentifier, requestContext.userAgent(), true)
                  .map(
                      keyspaceSchemaObject ->
                          contextBuilderSupplier
                              .getBuilder(keyspaceSchemaObject)
                              .withCommandName(command.getClass().getSimpleName())
                              .withRequestContext(requestContext)
                              .build());
            });
  }

  /**
   * Process a collection-level command and map its result to an MCP tool response. See {@link
   * #runTableCommand} for how the schema object is resolved.
   */
  public Uni<ToolResponse> processCollectionCommand(
      String keyspace, String collection, CollectionCommand command) {
    return runSchemaObjectCommand(
            keyspace,
            collection,
            command,
            ApiFeature.MCP,
            command.isForceSchemaRefresh(),
            false,
            Set.of())
        .map(this::toToolResponse);
  }

  /**
   * Run a command on a table and return its {@link CommandResult}, so that one MCP tool call can
   * chain several commands. This is fully asynchronous as it needs to resolve the SchemaObject
   * dynamically from the SchemaCache and configure Vector search context if applicable, before
   * delegating execution to the command processor. It applies everything {@link #processCommand}
   * applies: request logging, the OAuth scope check, command validation, setup failure handling and
   * closing the command context.
   *
   * <p>Accepts tables only. When the name resolves to a collection, or to a table missing any of
   * {@code requiredColumns}, the result carries {@code MCP_MEMORY_TABLE_INCOMPATIBLE} and the
   * command is not executed.
   *
   * @param requiredFeature The feature that must be enabled, otherwise the result carries the
   *     feature's "not enabled" error and the command is not executed
   * @param forceSchemaRefresh Whether to bypass the schema cache when resolving the table
   * @param requiredColumns Column names that must exist on the resolved table, or empty to skip the
   *     column check
   */
  public Uni<CommandResult> runTableCommand(
      String keyspace,
      String table,
      CollectionCommand command,
      ApiFeature requiredFeature,
      boolean forceSchemaRefresh,
      Set<String> requiredColumns) {
    return runSchemaObjectCommand(
        keyspace, table, command, requiredFeature, forceSchemaRefresh, true, requiredColumns);
  }

  /**
   * Runs a command on a table or collection; {@code tableOnly} rejects collections and verifies
   * {@code requiredColumns} before creating an embedding provider or executing the command.
   */
  private Uni<CommandResult> runSchemaObjectCommand(
      String keyspace,
      String table,
      CollectionCommand command,
      ApiFeature requiredFeature,
      boolean forceSchemaRefresh,
      boolean tableOnly,
      Set<String> requiredColumns) {
    return runCommand(
        keyspace,
        () -> {
          var requestContext = createRequestContext();
          if (!requestContext.apiFeatures().isFeatureEnabled(requiredFeature)) {
            throw featureNotEnabled(requiredFeature);
          }
          var unscopedSchemaIdentifier =
              new UnscopedSchemaObjectIdentifier.DefaultKeyspaceScopedName(
                  cqlIdentifierFromUserInput(keyspace), cqlIdentifierFromUserInput(table));

          return schemaObjectCacheSupplier
              .get()
              .getTableBased(
                  requestContext,
                  unscopedSchemaIdentifier,
                  requestContext.userAgent(),
                  forceSchemaRefresh)
              .map(
                  schemaObject -> {
                    if (tableOnly && schemaObject.type() != SchemaObjectType.TABLE) {
                      // Thrown before any context exists, so there is nothing to close.
                      throw SchemaException.Code.MCP_MEMORY_TABLE_INCOMPATIBLE.get(
                          "keyspace",
                          keyspace,
                          "table",
                          table,
                          "detail",
                          "It is a collection, not a table.");
                    }
                    if (tableOnly
                        && !requiredColumns.isEmpty()
                        && schemaObject instanceof TableSchemaObject tableSchema
                        && tableSchema.tableMetadata() != null) {
                      Set<String> existing =
                          tableSchema.tableMetadata().getColumns().keySet().stream()
                              .map(CqlIdentifier::asInternal)
                              .collect(Collectors.toSet());
                      List<String> missing =
                          requiredColumns.stream()
                              .filter(column -> !existing.contains(column))
                              .sorted()
                              .toList();
                      if (!missing.isEmpty()) {
                        throw SchemaException.Code.MCP_MEMORY_TABLE_INCOMPATIBLE.get(
                            "keyspace",
                            keyspace,
                            "table",
                            table,
                            "detail",
                            "Missing expected columns: " + String.join(", ", missing) + ".");
                      }
                    }
                    VectorColumnDefinition vectorColDef = null;
                    if (schemaObject.type() == SchemaObjectType.COLLECTION) {
                      vectorColDef =
                          schemaObject
                              .vectorConfig()
                              .getColumnDefinition(VECTOR_EMBEDDING_TEXT_FIELD)
                              .orElse(null);
                    } else if (schemaObject.type() == SchemaObjectType.TABLE) {
                      vectorColDef =
                          schemaObject
                              .vectorConfig()
                              .getFirstVectorColumnWithVectorizeDefinition()
                              .orElse(null);
                    }

                    EmbeddingProvider embeddingProvider = null;
                    if (vectorColDef != null && vectorColDef.vectorizeDefinition() != null) {
                      embeddingProvider =
                          embeddingProviderFactory.create(
                              requestContext.tenant(),
                              requestContext.providerAuthToken(),
                              vectorColDef.vectorizeDefinition().provider(),
                              vectorColDef.vectorizeDefinition().modelName(),
                              vectorColDef.vectorSize(),
                              vectorColDef.vectorizeDefinition().parameters(),
                              vectorColDef.vectorizeDefinition().authentication(),
                              command.getClass().getSimpleName());
                    }

                    return contextBuilderSupplier
                        .getBuilder(schemaObject)
                        .withEmbeddingProvider(embeddingProvider)
                        .withCommandName(command.getClass().getSimpleName())
                        .withRequestContext(requestContext)
                        .build();
                  });
        },
        command,
        requiredFeature);
  }

  /**
   * Run a keyspace-level command and return its {@link CommandResult}, with the same handling as
   * {@link #runTableCommand}.
   *
   * @param requiredFeature The feature that must be enabled, otherwise the result carries the
   *     feature's "not enabled" error and the command is not executed
   */
  public Uni<CommandResult> runKeyspaceCommand(
      String keyspace, KeyspaceCommand command, ApiFeature requiredFeature) {
    return runCommand(
        keyspace,
        () -> buildKeyspaceContext(keyspace, command, requiredFeature),
        command,
        requiredFeature);
  }

  /**
   * Checks authorization details (when bearer auth is enabled) and the required feature flag before
   * a multi-command MCP tool validates arguments or runs preliminary reads.
   *
   * @param keyspace The target keyspace, or null when no valid keyspace is known yet
   * @param requiredFeature The feature flag required for the tool
   * @param requiredScope The scope representing the tool's action in {@code astra_auth_details}
   * @return Empty when allowed, or the {@link APIException} that ends the tool call
   */
  public Optional<APIException> checkToolAccess(
      String keyspace, ApiFeature requiredFeature, McpOAuthScope requiredScope) {
    RoutingContext routingContext = routingContextProvider.get();
    McpRequestLogging.activate(routingContext);
    if (oauthMetadata.bearerEnabled()) {
      var databaseId = tenantResolver.get().resolve(routingContext, null).toString();
      if (!(securityIdentityProvider.get().getPrincipal() instanceof JsonWebToken jwt)) {
        return Optional.of(
            APISecurityException.Code.TOKEN_AUTHORIZATION_DETAILS_DENIED.get(
                "reason", "no JWT principal is present"));
      }
      var denial =
          requiredScope.denialReason(jwt.getClaim("astra_auth_details"), databaseId, keyspace);
      if (denial.isPresent()) {
        return Optional.of(
            APISecurityException.Code.TOKEN_AUTHORIZATION_DETAILS_DENIED.get(
                "reason", denial.get()));
      }
    }
    var features =
        ApiFeatures.fromConfigAndRequest(
            ConfigPreLoader.getPreLoadOrEmpty().get(FeaturesConfig.class),
            new RequestContext.HttpHeaderAccess(routingContext.request().headers()));
    if (!features.isFeatureEnabled(requiredFeature)) {
      return Optional.of(featureNotEnabled(requiredFeature));
    }
    return Optional.empty();
  }

  /**
   * Run a database-level command and return its {@link CommandResult}, with the same handling as
   * {@link #runTableCommand}; the context comes from {@link #buildDatabaseContext}.
   *
   * @param requiredFeature The feature that must be enabled, otherwise the result carries the
   *     feature's "not enabled" error and the command is not executed
   */
  public Uni<CommandResult> runDatabaseCommand(GeneralCommand command, ApiFeature requiredFeature) {
    return runCommand(
        targetKeyspace(command),
        () -> buildDatabaseContext(command, requiredFeature),
        command,
        requiredFeature);
  }

  /**
   * Normalize context setup failures, then process a command and map its result to an MCP tool
   * response.
   *
   * @param contextSupplier Builds the command context after request logging is active
   * @param command The command to execute
   * @return Uni of ToolResponse
   */
  public Uni<ToolResponse> processCommand(
      Supplier<Uni<CommandContext<?>>> contextSupplier, Command command) {
    return processCommand(targetKeyspace(command), contextSupplier, command);
  }

  public Uni<ToolResponse> processCommand(
      String keyspace, Supplier<Uni<CommandContext<?>>> contextSupplier, Command command) {
    return runCommand(keyspace, contextSupplier, command, ApiFeature.MCP).map(this::toToolResponse);
  }

  private Uni<CommandResult> runCommand(
      String keyspace,
      Supplier<Uni<CommandContext<?>>> contextSupplier,
      Command command,
      ApiFeature requiredFeature) {
    return Uni.createFrom()
        .deferred(
            () -> {
              RoutingContext routingContext = null;
              Uni<CommandContext<?>> contextUni;
              try {
                routingContext = routingContextProvider.get();
                // Mutiny captures context when callbacks are assembled.
                McpRequestLogging.activate(routingContext);
                requireOAuthScope(routingContext, McpOAuthScope.requiredFor(command.commandName()));
                requireAuthorizationDetails(routingContext, command, keyspace);
                var violations = validator.validate(command);
                if (!violations.isEmpty()) {
                  throw new ConstraintViolationException(violations);
                }
                contextUni = contextSupplier.get();
              } catch (Exception failure) {
                contextUni = Uni.createFrom().failure(failure);
              }
              RoutingContext capturedContext = routingContext;
              return contextUni
                  .onItemOrFailure()
                  .transformToUni(
                      (context, failure) ->
                          failure == null
                              // Command metrics read the clauses again and can rethrow an API
                              // error after the processor has handled it. HTTP maps it here too.
                              ? executeCommand(context, command, requiredFeature)
                                  .map(result -> filterKeyspacesResult(context, command, result))
                                  .onFailure(APIException.class)
                                  .recoverWithUni(this::handleSetupFailure)
                              : handleSetupFailure(failure))
                  .invoke(result -> challengeIfUnauthenticated(capturedContext, result))
                  .invoke(result -> McpRequestLogging.commandCompleted(command, result))
                  .onFailure()
                  .invoke(failure -> McpRequestLogging.commandFailed(command));
            });
  }

  void requireOAuthScopeForTool(String toolName) {
    if (!oauthMetadata.bearerEnabled()) {
      return;
    }
    McpOAuthScope.requiredForTool(toolName)
        .ifPresent(scope -> requireOAuthScope(routingContextProvider.get(), scope));
  }

  private ToolResponse toToolResponse(CommandResult result) {
    return result.toToolResponse();
  }

  private void challengeIfUnauthenticated(RoutingContext routingContext, CommandResult result) {
    if (oauthMetadata.bearerEnabled()
        && result.errors().stream()
            .anyMatch(
                error ->
                    APISecurityException.Code.UNAUTHENTICATED_REQUEST
                        .name()
                        .equals(error.errorCode()))) {
      var context = routingContext != null ? routingContext : routingContextProvider.get();
      context
          .response()
          .setStatusCode(Response.Status.UNAUTHORIZED.getStatusCode())
          .putHeader(
              HttpHeaders.WWW_AUTHENTICATE, oauthMetadata.challenge(context).orElse("Bearer"));
      throw new McpException(
          "Authentication token is no longer accepted by the database",
          JsonRpcErrorCodes.SECURITY_ERROR);
    }
  }

  private void requireOAuthScope(RoutingContext context, McpOAuthScope requiredScope) {
    if (!oauthMetadata.bearerEnabled()) {
      return;
    }
    // shortcut: Okta puts scopes in an scp array unless it is set up to add a scope claim; remove
    // the fallback once the token issuer is confirmed to send scope.
    if (securityIdentityProvider.get().getPrincipal() instanceof JsonWebToken jwt
        && requiredScope.isGrantedBy(jwt.claim("scope").orElseGet(() -> jwt.getClaim("scp")))) {
      return;
    }

    // The transport writes the JSON-RPC error using this HTTP status and challenge.
    context
        .response()
        .setStatusCode(Response.Status.FORBIDDEN.getStatusCode())
        .putHeader(
            HttpHeaders.WWW_AUTHENTICATE,
            oauthMetadata.insufficientScopeChallenge(context, requiredScope.value()));
    throw new McpException(
        "Insufficient OAuth scope: requires " + requiredScope.value(),
        JsonRpcErrorCodes.SECURITY_ERROR);
  }

  /**
   * Apply the limits in the token's {@code astra_auth_details} claim. This runs after the scope
   * check and before bean validation, so the claim can only narrow what the scope grants. Denials
   * return a completed tool error over HTTP 200 because OAuth step-up cannot grant access.
   *
   * @param keyspace The keyspace the command acts on, or null when it acts on none
   */
  private void requireAuthorizationDetails(
      RoutingContext routingContext, Command command, String keyspace) {
    if (!oauthMetadata.bearerEnabled()) {
      return;
    }
    var databaseId = tenantResolver.get().resolve(routingContext, null).toString();
    var requiredScope = McpOAuthScope.requiredFor(command.commandName());
    if (!(securityIdentityProvider.get().getPrincipal() instanceof JsonWebToken jwt)) {
      throw APISecurityException.Code.TOKEN_AUTHORIZATION_DETAILS_DENIED.get(
          "reason", "no JWT principal is present");
    }
    requiredScope
        .denialReason(jwt.getClaim("astra_auth_details"), databaseId, keyspace)
        .ifPresent(
            reason -> {
              throw APISecurityException.Code.TOKEN_AUTHORIZATION_DETAILS_DENIED.get(
                  "reason", reason);
            });
  }

  private CommandResult filterKeyspacesResult(
      CommandContext<?> context, Command command, CommandResult result) {
    if (!oauthMetadata.bearerEnabled()
        || !(command instanceof FindKeyspacesCommand || command instanceof FindNamespacesCommand)
        || !(securityIdentityProvider.get().getPrincipal() instanceof JsonWebToken jwt)) {
      return result;
    }
    var allowed =
        McpOAuthScope.READ.allowedKeyspaces(
            jwt.getClaim("astra_auth_details"), context.requestContext().tenant().toString());
    if (allowed.isEmpty()) {
      return result;
    }
    Set<String> permitted = allowed.get();
    CommandStatus key =
        result.status().containsKey(CommandStatus.EXISTING_KEYSPACES)
            ? CommandStatus.EXISTING_KEYSPACES
            : CommandStatus.EXISTING_NAMESPACES;
    if (!(result.status().get(key) instanceof List<?> listed)) {
      return result;
    }
    List<String> filtered =
        listed.stream()
            .filter(String.class::isInstance)
            .map(String.class::cast)
            .filter(permitted::contains)
            .toList();
    var updatedStatus = new HashMap<>(result.status());
    updatedStatus.put(key, filtered);
    return new CommandResult(result.data(), updatedStatus, result.errors());
  }

  private static String targetKeyspace(Command command) {
    return switch (command) {
      case CreateKeyspaceCommand create -> create.name();
      case CreateNamespaceCommand create -> create.name();
      case DropKeyspaceCommand drop -> drop.name();
      case DropNamespaceCommand drop -> drop.name();
      default -> null;
    };
  }

  private Uni<CommandResult> executeCommand(
      CommandContext<?> context, Command command, ApiFeature requiredFeature) {
    // Defer the feature check and processor call so synchronous failures still close the context.
    return Uni.createFrom()
        .deferred(
            () -> {
              if (!context.apiFeatures().isFeatureEnabled(requiredFeature)) {
                return Uni.createFrom()
                    .item(
                        CommandResult.statusOnlyBuilder(context.requestTracing())
                            .addThrowable(featureNotEnabled(requiredFeature))
                            .build());
              }
              return meteredCommandProcessor.processCommand(context, command);
            })
        .onTermination()
        .invoke(
            () -> {
              try {
                context.close();
              } catch (Exception e) {
                LOGGER.error(
                    "Error closing the command context for requestContext={}",
                    context.requestContext(),
                    e);
              }
            });
  }

  private static APIException featureNotEnabled(ApiFeature feature) {
    return switch (feature) {
      case MCP -> SchemaException.Code.MCP_FEATURE_NOT_ENABLED.get();
      case MCP_MEMORY -> SchemaException.Code.MCP_MEMORY_FEATURE_NOT_ENABLED.get();
      default ->
          throw new IllegalArgumentException("No MCP feature-not-enabled error for " + feature);
    };
  }

  private Uni<CommandResult> handleSetupFailure(Throwable failure) {
    // Synchronous cache reads use CompletableFuture.join(), unlike the asynchronous cache path.
    while (failure instanceof CompletionException && failure.getCause() != null) {
      failure = failure.getCause();
    }

    if (failure instanceof ConstraintViolationException validationFailure) {
      return Uni.createFrom()
          .item(
              FrameworkExceptionMapper.constraintViolationResult(
                  validationFailure.getConstraintViolations()));
    }

    // HTTP authentication, protocol errors, and framework control signals retain their own
    // handling. APISecurityException is not among them: the database raises it after HTTP
    // authentication has admitted the request, so it is returned below as a tool error.
    if (failure instanceof Error
        || failure instanceof SecurityException
        || failure instanceof AuthenticationException
        || failure instanceof McpException
        || failure instanceof InputRequiredException
        || failure instanceof Cancellation.OperationCancellationException
        || failure instanceof CancellationException
        || (failure instanceof WebApplicationException webFailure
            && (webFailure.getResponse().getStatus() == 401
                || webFailure.getResponse().getStatus() == 403))) {
      return Uni.createFrom().failure(failure);
    }

    // Only APIException messages are intended for clients. Arbitrary setup failures may include
    // credentials or provider payloads, so do not pass them to the generic throwable mapper.
    if (!(failure instanceof APIException)) {
      McpRequestLogging.setupFailed();
    }
    var error =
        failure instanceof APIException apiException
            ? apiException
            : ServerException.Code.UNEXPECTED_SERVER_ERROR.withPreformattedMessage(
                "Unable to prepare the tool request. Retry the request or contact support.");
    return Uni.createFrom()
        .item(CommandResult.statusOnlyBuilder(RequestTracing.NO_OP).addThrowable(error).build());
  }

  /**
   * Create a {@link RequestContext} for the current MCP request. Uses the MCP-specific constructor
   * that resolves the auth token from {@link SecurityIdentity} instead of JAX-RS {@link
   * jakarta.ws.rs.core.SecurityContext}.
   */
  private RequestContext createRequestContext() {
    return new RequestContext(
        routingContextProvider.get(),
        securityIdentityProvider.get(),
        tenantResolver,
        tokenResolver,
        embeddingCredentialsResolver);
  }
}
