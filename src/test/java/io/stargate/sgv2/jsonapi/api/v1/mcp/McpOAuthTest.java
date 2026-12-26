package io.stargate.sgv2.jsonapi.api.v1.mcp;

import static io.restassured.RestAssured.given;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpHttpTestSupport.assertResponseComplete;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpHttpTestSupport.assertRpcError;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpHttpTestSupport.bareRequest;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpHttpTestSupport.request;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpHttpTestSupport.rpcPayload;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpOAuthTestSupport.AUTH_SERVER;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpOAuthTestSupport.FIRST_ORG;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpOAuthTestSupport.FIRST_SUBJECT;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpOAuthTestSupport.PUBLIC_BASE;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpOAuthTestSupport.SECOND_ORG;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpOAuthTestSupport.SECOND_SUBJECT;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpOAuthTestSupport.token;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpOAuthTestSupport.tokenWithClaim;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpOAuthTestSupport.tokenWithScope;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import io.quarkiverse.mcp.server.JsonRpcErrorCodes;
import io.quarkus.test.junit.QuarkusMock;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import io.restassured.response.Response;
import io.restassured.specification.RequestSpecification;
import io.smallrye.mutiny.Uni;
import io.stargate.sgv2.jsonapi.api.model.command.CommandContext;
import io.stargate.sgv2.jsonapi.api.model.command.CommandResult;
import io.stargate.sgv2.jsonapi.api.model.command.CommandStatus;
import io.stargate.sgv2.jsonapi.api.model.command.tracing.RequestTracing;
import io.stargate.sgv2.jsonapi.api.request.RequestContext;
import io.stargate.sgv2.jsonapi.api.request.tenant.Tenant;
import io.stargate.sgv2.jsonapi.config.DatabaseType;
import io.stargate.sgv2.jsonapi.exception.APISecurityException;
import io.stargate.sgv2.jsonapi.service.schema.SchemaObjectCache;
import io.stargate.sgv2.jsonapi.service.schema.SchemaObjectCacheSupplier;
import io.stargate.sgv2.jsonapi.testresource.NoGlobalResourcesTestProfile;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

@QuarkusTest
@TestProfile(McpOAuthTest.OAuthProfile.class)
class McpOAuthTest extends McpOAuthRoutingTestBase {
  // The tests run against a single-tenant database, whose id is fixed.
  private static final String DATABASE_ID = Tenant.create(DatabaseType.CASSANDRA, null).toString();

  @Test
  void validJwtListsToolsWithoutAStoredSession() {
    String credential = firstToken();
    for (int id = 1; id <= 2; id++) {
      var response =
          catalogRequest(id).header("Authorization", "Bearer " + credential).post(mcpPath());
      assertResponseComplete(response, id);
      assertThat(response.header("Mcp-Session-Id")).isNull();
      assertThat(response.jsonPath().getList("result.tools.name", String.class))
          .contains("findKeyspaces", "findEmbeddingProviders", "findOne", "insertOne");
    }
  }

  @Test
  void oauthToolCallsKeepExplicitProviderKeysSeparateFromTheDatabaseToken() {
    var context = captureCredentials();
    var response =
        providerRequest(1)
            .header("Authorization", "Bearer " + firstToken())
            .header("x-embedding-api-key", "embedding-key")
            .header("reranking-api-key", "reranking-key")
            .post(mcpPath());

    assertResponseComplete(response, 1);
    assertThat(context.get().embedding().apiKey()).contains("embedding-key");
    assertThat(context.get().reranking().apiKey()).isEqualTo("reranking-key");
    assertThat(context.get().providerAuthToken()).isNull();
  }

  @Test
  void memoryEndpointIsNotPublishedWhileItsFeatureIsOff() {
    // This profile enables mcp but leaves mcp-memory unset, and lists no memory audience.
    var response =
        request("tools/list")
            .body(McpHttpTestSupport.rpcPayload(1, "tools/list", Map.of()))
            .post("/v1/mcp/memory");

    assertThat(response.statusCode()).as(response.asString()).isEqualTo(401);
    assertThat(String.valueOf(response.header("WWW-Authenticate")))
        .doesNotContain("resource_metadata");
    assertThat(given().get(McpOAuthTestSupport.METADATA_PATH + "/v1/mcp/memory").statusCode())
        .isEqualTo(404);
  }

  @Test
  void fixedBaseAcceptsATokenThatAlsoNamesOtherResources() {
    String jwt =
        token(
            FIRST_SUBJECT,
            FIRST_ORG,
            "read-role",
            expectedResource(),
            "https://other.example.test/v1/mcp");

    assertResponseComplete(
        catalogRequest(1).header("Authorization", "Bearer " + jwt).post(mcpPath()), 1);
  }

  @Test
  void readScopeCannotRunAWriteToolEvenWithAWriteRole() {
    String jwt =
        tokenWithScope(FIRST_SUBJECT, FIRST_ORG, "write-role", "astra:db:read", expectedResource());
    var response =
        toolRequest(
                "insertOne",
                Map.of("keyspace", "test", "collection", "test", "document", Map.of("x", 1)))
            .header("Authorization", "Bearer " + jwt)
            .post(mcpPath());

    assertInsufficientScope(response, "astra:db:write");
    verifyNoInteractions(commandProcessor);
  }

  @Test
  void databaseDenialDuringSchemaLookupReturnsToolError() {
    var cache = mock(SchemaObjectCache.class);
    when(cache.getDatabase(any(), any(), any()))
        .thenReturn(Uni.createFrom().failure(databaseDenial()));

    var supplier = mock(SchemaObjectCacheSupplier.class);
    when(supplier.get()).thenReturn(cache);
    QuarkusMock.installMockForType(supplier, SchemaObjectCacheSupplier.class);
    assertDatabaseDenial();
    verifyNoInteractions(commandProcessor);
  }

  @Test
  void databaseDenialDuringExecutionReturnsToolError() {
    var denied =
        CommandResult.statusOnlyBuilder(RequestTracing.NO_OP)
            .addThrowable(databaseDenial())
            .build();
    when(commandProcessor.processCommand(any(), any()))
        .thenReturn(Uni.createFrom().item(denied).emitOn(ForkJoinPool.commonPool()));
    assertDatabaseDenial();
  }

  @Test
  void unauthenticatedDatabaseErrorDuringExecutionReturnsHttp401Challenge() {
    var unauthenticated =
        CommandResult.statusOnlyBuilder(RequestTracing.NO_OP)
            .addThrowable(APISecurityException.Code.UNAUTHENTICATED_REQUEST.get())
            .build();
    when(commandProcessor.processCommand(any(), any()))
        .thenReturn(Uni.createFrom().item(unauthenticated).emitOn(ForkJoinPool.commonPool()));

    var response =
        providerRequest(1).header("Authorization", "Bearer " + firstToken()).post(mcpPath());
    assertChallenge(response);
    assertThat(response.jsonPath().getInt("error.code"))
        .isEqualTo(JsonRpcErrorCodes.SECURITY_ERROR);
  }

  @Test
  void unauthenticatedDatabaseErrorDuringSchemaLookupReturnsHttp401Challenge() {
    var cache = mock(SchemaObjectCache.class);
    when(cache.getDatabase(any(), any(), any()))
        .thenReturn(
            Uni.createFrom().failure(APISecurityException.Code.UNAUTHENTICATED_REQUEST.get()));

    var supplier = mock(SchemaObjectCacheSupplier.class);
    when(supplier.get()).thenReturn(cache);
    QuarkusMock.installMockForType(supplier, SchemaObjectCacheSupplier.class);

    var response =
        providerRequest(1).header("Authorization", "Bearer " + firstToken()).post(mcpPath());
    assertChallenge(response);
    verifyNoInteractions(commandProcessor);
  }

  private APISecurityException databaseDenial() {
    return APISecurityException.Code.UNAUTHORIZED_ACCESS.get(
        Map.of("keyspace", "test", "table", "items"));
  }

  private void assertDatabaseDenial() {
    assertDatabaseDenial(
        providerRequest(1).header("Authorization", "Bearer " + firstToken()).post(mcpPath()));
  }

  private void assertDatabaseDenial(Response response) {
    assertThat(response.statusCode()).as(response.asString()).isEqualTo(200);
    assertThat(response.header("WWW-Authenticate")).isNull();
    assertThat(response.jsonPath().getBoolean("result.isError")).isTrue();
    assertThat(
            response.jsonPath().getList("result.structuredContent.errors.errorCode", String.class))
        .containsExactly("UNAUTHORIZED_ACCESS");
  }

  @Test
  void writeScopeCannotRunSchemaChanges() {
    String jwt =
        tokenWithScope(
            FIRST_SUBJECT, FIRST_ORG, "admin-role", "astra:db:write", expectedResource());
    var response =
        toolRequest("createKeyspace", Map.of("name", "test"))
            .header("Authorization", "Bearer " + jwt)
            .post(mcpPath());

    assertInsufficientScope(response, "astra:db:admin");
    verifyNoInteractions(commandProcessor);
  }

  @Test
  void adminScopeCannotDrop() {
    String jwt =
        tokenWithScope(
            FIRST_SUBJECT, FIRST_ORG, "admin-role", "astra:db:admin", expectedResource());
    var response =
        toolRequest("dropKeyspace", Map.of("name", "test"))
            .header("Authorization", "Bearer " + jwt)
            .post(mcpPath());

    assertInsufficientScope(response, "astra:db:drop");
    verifyNoInteractions(commandProcessor);
  }

  @Test
  void authorizationDetailsThatCoverTheCallLetItRun() {
    captureCredentials();
    String jwt =
        tokenWithDetails(
            "astra:db:read",
            Map.of(
                "type",
                "astra_database",
                "database_id",
                DATABASE_ID,
                "keyspaces",
                List.of("ks1"),
                "actions",
                List.of("read")));

    assertResponseComplete(
        providerRequest(1).header("Authorization", "Bearer " + jwt).post(mcpPath()), 1);
  }

  @Test
  void authorizationDetailsLetAListedKeyspaceReachTheDatabase() {
    var cache = mock(SchemaObjectCache.class);
    when(cache.getKeyspace(any(), any(), any(), anyBoolean()))
        .thenReturn(Uni.createFrom().failure(databaseDenial()));
    var supplier = mock(SchemaObjectCacheSupplier.class);
    when(supplier.get()).thenReturn(cache);
    QuarkusMock.installMockForType(supplier, SchemaObjectCacheSupplier.class);
    String jwt =
        tokenWithDetails(
            "astra:db:read", Map.of("type", "astra_database", "keyspaces", List.of("ks1")));

    // The database answers, so the claim let the call through.
    assertDatabaseDenial(
        toolRequest("findCollections", Map.of("keyspace", "ks1"))
            .header("Authorization", "Bearer " + jwt)
            .post(mcpPath()));
  }

  @Test
  void authorizationDetailsBlockAKeyspaceTheyDoNotList() {
    String jwt =
        tokenWithDetails(
            "astra:db:read", Map.of("type", "astra_database", "keyspaces", List.of("ks1")));

    var message =
        assertBlockedByAuthorizationDetails(
            toolRequest("findCollections", Map.of("keyspace", "ks2"))
                .header("Authorization", "Bearer " + jwt)
                .post(mcpPath()));
    assertThat(message).contains("keyspace 'ks2'").doesNotContain("ks1");
  }

  @Test
  void authorizationDetailsBlockACollectionInAKeyspaceTheyDoNotList() {
    String jwt =
        tokenWithDetails(
            "astra:db:write", Map.of("type", "astra_database", "keyspaces", List.of("ks1")));

    // The collection has the listed keyspace's name, so the check must read the keyspace argument.
    var message =
        assertBlockedByAuthorizationDetails(
            toolRequest(
                    "insertOne",
                    Map.of("keyspace", "ks2", "collection", "ks1", "document", Map.of("x", 1)))
                .header("Authorization", "Bearer " + jwt)
                .post(mcpPath()));
    assertThat(message).contains("keyspace 'ks2'").doesNotContain("ks1");
  }

  @ParameterizedTest
  @CsvSource({"createKeyspace, astra:db:admin", "dropKeyspace, astra:db:drop"})
  void authorizationDetailsBlockCreatingOrDroppingAKeyspaceTheyDoNotList(
      String tool, String scope) {
    String jwt =
        tokenWithDetails(scope, Map.of("type", "astra_database", "keyspaces", List.of("ks1")));

    var message =
        assertBlockedByAuthorizationDetails(
            toolRequest(tool, Map.of("name", "ks2"))
                .header("Authorization", "Bearer " + jwt)
                .post(mcpPath()));
    assertThat(message).contains("keyspace 'ks2'").doesNotContain("ks1");
  }

  @Test
  void authorizationDetailsBlockAnActionTheyDoNotList() {
    String jwt =
        tokenWithDetails(
            "astra:db:write", Map.of("type", "astra_database", "actions", List.of("read")));

    var message =
        assertBlockedByAuthorizationDetails(
            toolRequest(
                    "insertOne",
                    Map.of("keyspace", "ks1", "collection", "items", "document", Map.of("x", 1)))
                .header("Authorization", "Bearer " + jwt)
                .post(mcpPath()));
    assertThat(message).contains("action 'write'");
  }

  @Test
  void authorizationDetailsForAnotherDatabaseBlockTheCall() {
    String jwt =
        tokenWithDetails(
            "astra:db:read", Map.of("type", "astra_database", "database_id", "another-database"));

    var message =
        assertBlockedByAuthorizationDetails(
            providerRequest(1).header("Authorization", "Bearer " + jwt).post(mcpPath()));
    assertThat(message).contains("database_id").doesNotContain("another-database");
  }

  @Test
  void authorizationDetailsWithoutAnAstraDatabaseEntryBlockTheCall() {
    String jwt = tokenWithDetails("astra:db:read", Map.of("type", "astra_db"));

    assertBlockedByAuthorizationDetails(
        providerRequest(1).header("Authorization", "Bearer " + jwt).post(mcpPath()));
  }

  @Test
  void scopeCheckRunsBeforeArgumentGuardrail() {
    String jwt =
        tokenWithScope(FIRST_SUBJECT, FIRST_ORG, "read-role", "astra:db:read", expectedResource());
    var response =
        toolRequest("deleteCollection", Map.of("keyspace", "ks1", "bogus", 1))
            .header("Authorization", "Bearer " + jwt)
            .post(mcpPath());

    assertInsufficientScope(response, "astra:db:drop");
    verifyNoInteractions(commandProcessor);
  }

  @Test
  void authorizationDetailsCheckRunsBeforeBeanValidation() {
    String jwt =
        tokenWithDetails(
            "astra:db:write",
            Map.of(
                "type",
                "astra_database",
                "keyspaces",
                List.of("ks1"),
                "actions",
                List.of("write")));
    var response =
        toolRequest(
                "insertMany",
                Map.of("keyspace", "ks2", "collection", "items", "documents", List.of()))
            .header("Authorization", "Bearer " + jwt)
            .post(mcpPath());

    var message = assertBlockedByAuthorizationDetails(response);
    assertThat(message).contains("keyspace 'ks2'").doesNotContain("ks1");
  }

  @Test
  void findKeyspacesFiltersKeyspacesByAuthorizationDetails() {
    when(commandProcessor.processCommand(any(), any()))
        .thenAnswer(
            invocation -> {
              CommandContext<?> context = invocation.getArgument(0);
              return Uni.createFrom()
                  .item(
                      CommandResult.statusOnlyBuilder(context.requestTracing())
                          .addStatus(CommandStatus.EXISTING_KEYSPACES, List.of("ks1", "ks2", "ks3"))
                          .build());
            });
    String restrictedJwt =
        tokenWithClaim(
            "astra:db:read",
            "astra_auth_details",
            List.of(
                Map.of(
                    "type",
                    "astra_database",
                    "keyspaces",
                    List.of("ks1"),
                    "actions",
                    List.of("read")),
                Map.of(
                    "type",
                    "astra_database",
                    "keyspaces",
                    List.of("ks3"),
                    "actions",
                    List.of("write")),
                Map.of(
                    "type",
                    "astra_database",
                    "keyspaces",
                    List.of("ks2"),
                    "actions",
                    List.of("admin"))),
            expectedResource());

    var filtered =
        toolRequest("findKeyspaces", Map.of())
            .header("Authorization", "Bearer " + restrictedJwt)
            .post(mcpPath());
    assertResponseComplete(filtered, 1);
    assertThat(
            filtered.jsonPath().getList("result.structuredContent.status.keyspaces", String.class))
        .containsExactly("ks1", "ks3");

    String unrestrictedJwt =
        tokenWithDetails(
            "astra:db:read", Map.of("type", "astra_database", "actions", List.of("read")));
    var unfiltered =
        toolRequest("findKeyspaces", Map.of())
            .header("Authorization", "Bearer " + unrestrictedJwt)
            .post(mcpPath());
    assertResponseComplete(unfiltered, 1);
    assertThat(
            unfiltered
                .jsonPath()
                .getList("result.structuredContent.status.keyspaces", String.class))
        .containsExactly("ks1", "ks2", "ks3");
  }

  @Test
  void toolsListHidesToolsDisallowedByAuthorizationDetailsActions() {
    String readOnlyDetails =
        tokenWithDetails(
            "astra:db:read", Map.of("type", "astra_database", "actions", List.of("read")));
    var readResponse =
        catalogRequest(1).header("Authorization", "Bearer " + readOnlyDetails).post(mcpPath());
    assertResponseComplete(readResponse, 1);
    assertThat(readResponse.jsonPath().getList("result.tools.name", String.class))
        .containsExactlyInAnyOrder(
            "countDocuments",
            "estimatedDocumentCount",
            "find",
            "findAndRerank",
            "findCollections",
            "findEmbeddingProviders",
            "findKeyspaces",
            "findOne",
            "findRerankingProviders",
            "listIndexes",
            "listTables",
            "listTypes");

    String writeOnlyDetails =
        tokenWithDetails(
            "astra:db:write", Map.of("type", "astra_database", "actions", List.of("write")));
    var writeResponse =
        catalogRequest(2).header("Authorization", "Bearer " + writeOnlyDetails).post(mcpPath());
    assertResponseComplete(writeResponse, 2);
    assertThat(writeResponse.jsonPath().getList("result.tools.name", String.class))
        .contains("findOne", "insertOne", "deleteMany")
        .doesNotContain("createCollection", "dropTable", "deleteCollection");

    String otherDbDetails =
        tokenWithDetails(
            "astra:db:read", Map.of("type", "astra_database", "database_id", "another-database"));
    var otherDbResponse =
        catalogRequest(3).header("Authorization", "Bearer " + otherDbDetails).post(mcpPath());
    assertResponseComplete(otherDbResponse, 3);
    assertThat(otherDbResponse.jsonPath().getList("result.tools.name", String.class)).isEmpty();

    // Without astra_auth_details, all tools stay visible so step-up OAuth can still request scopes.
    var noDetailsResponse =
        catalogRequest(4).header("Authorization", "Bearer " + firstToken()).post(mcpPath());
    assertResponseComplete(noDetailsResponse, 4);
    assertThat(noDetailsResponse.jsonPath().getList("result.tools.name", String.class)).hasSize(35);
  }

  @ParameterizedTest
  @NullSource
  @ValueSource(strings = {"astra:db:read-extra", "astra:db:admin"})
  void readToolsRequireReadOrWriteScope(String scope) {
    String jwt = tokenWithScope(FIRST_SUBJECT, FIRST_ORG, "admin-role", scope, expectedResource());

    assertInsufficientScope(
        providerRequest(1).header("Authorization", "Bearer " + jwt).post(mcpPath()),
        "astra:db:read");
    verifyNoInteractions(commandProcessor);
  }

  @Test
  void anScpArrayGrantsAToolWhenTheTokenHasNoScope() {
    captureCredentials();
    String jwt =
        tokenWithClaim(null, "scp", List.of("openid", "astra:db:read"), expectedResource());

    assertResponseComplete(
        providerRequest(1).header("Authorization", "Bearer " + jwt).post(mcpPath()), 1);
  }

  @ParameterizedTest
  @CsvSource({", astra:db:admin", "astra:db:admin, astra:db:read"})
  void anScpArrayGrantsOnlyWhatItListsAndNeverAddsToScope(String scope, String scp) {
    String jwt = tokenWithClaim(scope, "scp", List.of(scp), expectedResource());

    assertInsufficientScope(
        providerRequest(1).header("Authorization", "Bearer " + jwt).post(mcpPath()),
        "astra:db:read");
    verifyNoInteractions(commandProcessor);
  }

  @ParameterizedTest
  @ValueSource(strings = {"2025-11-25", "2025-06-18"})
  void olderProtocolsNeedTheSameTokenAndScope(String version) {
    var initialize =
        Map.<String, Object>of(
            "protocolVersion",
            version,
            "capabilities",
            Map.of(),
            "clientInfo",
            Map.of("name", "oauth-compatibility-test", "version", "1"));
    var session =
        bareRequest()
            .header("Authorization", "Bearer " + firstToken())
            .body(rpcPayload(1, "initialize", initialize, null))
            .post(mcpPath());
    assertThat(session.statusCode()).as(session.asString()).isEqualTo(200);
    var sessionId = session.header("Mcp-Session-Id");
    assertThat(sessionId).isNotBlank();

    // The session does not stand in for the token or its scope on later requests.
    assertChallenge(olderProviderRequest(version, sessionId).post(mcpPath()));
    String wrongScope =
        tokenWithScope(
            FIRST_SUBJECT, FIRST_ORG, "admin-role", "astra:db:admin", expectedResource());
    assertInsufficientScope(
        olderProviderRequest(version, sessionId)
            .header("Authorization", "Bearer " + wrongScope)
            .post(mcpPath()),
        "astra:db:read");
    verifyNoInteractions(commandProcessor);
  }

  private static RequestSpecification olderProviderRequest(String version, String sessionId) {
    return bareRequest()
        .header("MCP-Protocol-Version", version)
        .header("Mcp-Session-Id", sessionId)
        .body(rpcPayload(1, "tools/call", Map.of("name", "findEmbeddingProviders"), null));
  }

  @ParameterizedTest
  @EnumSource(McpOAuthTestSupport.InvalidToken.class)
  void invalidBearerTokensCannotReachTheTool(McpOAuthTestSupport.InvalidToken kind) {
    var response =
        providerRequest(1)
            .header(
                "Authorization",
                "Bearer " + McpOAuthTestSupport.invalidToken(kind, expectedResource()))
            .post(mcpPath());

    assertChallenge(response);
    verifyNoInteractions(commandProcessor);
  }

  @Test
  void invalidBearerDoesNotFallBackToAnExistingLegacyToken() {
    var response =
        providerRequest(1)
            .header("Authorization", "Bearer malformed-access-token")
            .header("Token", "legacy-credential")
            .post(mcpPath());

    assertChallenge(response);
    assertThat(response.jsonPath().getInt("error.code"))
        .isEqualTo(JsonRpcErrorCodes.SECURITY_ERROR);
    assertThat(response.asString())
        .doesNotContain(
            "MISSING_AUTHENTICATION_TOKEN", "legacy-credential", "malformed-access-token");
    verifyNoInteractions(commandProcessor);
  }

  @ParameterizedTest
  @ValueSource(strings = {"Token", "X-Cassandra-Token"})
  void legacyTokenHeadersCannotAuthenticateOAuthOnlyMcp(String header) {
    var response = catalogRequest(1).header(header, "legacy-credential").post(mcpPath());

    assertChallenge(response);
    verifyNoInteractions(commandProcessor);
  }

  @Test
  void overlappingJwtRequestsKeepSeparateCredentialsWhenCompletedInReverseOrder() throws Exception {
    String firstToken = firstToken();
    String secondToken =
        tokenWithScope(
            SECOND_SUBJECT, SECOND_ORG, "write-role", "astra:db:write", expectedResource());
    var firstCompletion = new CompletableFuture<Integer>();
    var secondCompletion = new CompletableFuture<Integer>();
    var completions = Map.of(firstToken, firstCompletion, secondToken, secondCompletion);
    var started = new LinkedBlockingQueue<RequestContext>();
    when(commandProcessor.processCommand(any(), any()))
        .thenAnswer(
            invocation -> {
              CommandContext<?> context = invocation.getArgument(0);
              return Uni.createFrom()
                  .<Integer>emitter(
                      emitter -> {
                        started.add(context.requestContext());
                        var completion = completions.get(context.requestContext().authToken());
                        if (completion == null) {
                          emitter.fail(
                              new IllegalStateException("Expected the encoded access token"));
                        } else {
                          completion.thenAccept(emitter::complete);
                        }
                      })
                  .map(
                      value ->
                          CommandResult.statusOnlyBuilder(context.requestTracing())
                              .addStatus(CommandStatus.OK, value)
                              .build());
            });

    try (var clients = Executors.newFixedThreadPool(2);
        var worker = Executors.newSingleThreadExecutor()) {
      worker.submit(() -> {}).get();
      try {
        var firstResponse =
            clients.submit(
                () ->
                    providerRequest(1)
                        .header("Authorization", "Bearer " + firstToken)
                        .post(mcpPath()));
        var firstContext = started.poll(10, TimeUnit.SECONDS);
        assertThat(firstContext).isNotNull();
        var secondResponse =
            clients.submit(
                () ->
                    providerRequest(2)
                        .header("Authorization", "Bearer " + secondToken)
                        .post(mcpPath()));
        var secondContext = started.poll(10, TimeUnit.SECONDS);
        assertThat(secondContext).isNotNull();

        assertThat(firstContext).isNotSameAs(secondContext);
        assertThat(firstContext.authToken()).isEqualTo(firstToken);
        assertThat(secondContext.authToken()).isEqualTo(secondToken);
        assertThat(firstContext.requestId()).isNotEqualTo(secondContext.requestId());
        worker.submit(() -> secondCompletion.complete(2)).get(10, TimeUnit.SECONDS);
        assertThat(
                assertResponseComplete(secondResponse.get(10, TimeUnit.SECONDS), 2)
                    .getJsonObject("_meta")
                    .getJsonObject("status")
                    .getInteger("ok"))
            .isEqualTo(2);
        assertThat(firstResponse.isDone()).isFalse();
        worker.submit(() -> firstCompletion.complete(1)).get(10, TimeUnit.SECONDS);
        assertThat(
                assertResponseComplete(firstResponse.get(10, TimeUnit.SECONDS), 1)
                    .getJsonObject("_meta")
                    .getJsonObject("status")
                    .getInteger("ok"))
            .isEqualTo(1);
      } finally {
        firstCompletion.complete(1);
        secondCompletion.complete(2);
      }
    }
  }

  private RequestSpecification toolRequest(String name, Map<String, Object> args) {
    return request("tools/call")
        .header("Mcp-Name", name)
        .body(McpHttpTestSupport.toolPayload(1, name, args));
  }

  private String tokenWithDetails(String scope, Map<String, Object> entry) {
    return tokenWithClaim(scope, "astra_auth_details", List.of(entry), expectedResource());
  }

  private String assertBlockedByAuthorizationDetails(Response response) {
    assertThat(response.statusCode()).as(response.asString()).isEqualTo(200);
    assertThat(response.header("WWW-Authenticate")).isNull();
    assertThat(response.jsonPath().getBoolean("result.isError")).isTrue();
    assertThat(
            response.jsonPath().getList("result.structuredContent.errors.errorCode", String.class))
        .containsExactly("TOKEN_AUTHORIZATION_DETAILS_DENIED");
    verifyNoInteractions(commandProcessor);
    return response.jsonPath().getString("result.structuredContent.errors[0].message");
  }

  private void assertInsufficientScope(Response response, String requiredScope) {
    assertThat(assertRpcError(response, 403, JsonRpcErrorCodes.SECURITY_ERROR).getString("message"))
        .isEqualTo("Insufficient OAuth scope: requires " + requiredScope);
    assertThat(response.header("WWW-Authenticate"))
        .contains(
            "Bearer",
            "error=\"insufficient_scope\"",
            "scope=\"" + requiredScope + "\"",
            "resource_metadata=\"" + expectedMetadataUrl() + "\"");
  }

  public static class OAuthProfile implements NoGlobalResourcesTestProfile {
    @Override
    public Map<String, String> getConfigOverrides() {
      return Map.of(
          "stargate.feature.flags.mcp",
          "true",
          "stargate.auth.bearer.enabled",
          "true",
          McpOriginFilter.ALLOWED_ORIGINS,
          BROWSER_ORIGIN,
          "stargate.mcp.auth.server-url",
          AUTH_SERVER,
          "stargate.mcp.auth.public-base-url",
          PUBLIC_BASE,
          "mp.jwt.verify.issuer",
          AUTH_SERVER,
          "mp.jwt.verify.audiences",
          PUBLIC_BASE + "/v1/mcp",
          "mp.jwt.verify.publickey.location",
          "mcp-oauth-public-key.pem");
    }
  }
}
