package io.stargate.sgv2.jsonapi.api.v1.mcp;

import static io.restassured.RestAssured.config;
import static io.restassured.RestAssured.given;
import static io.restassured.config.HttpClientConfig.httpClientConfig;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpHttpTestSupport.assertResponseComplete;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpHttpTestSupport.request;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpHttpTestSupport.rpcPayload;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpOAuthTestSupport.AUTH_SERVER;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpOAuthTestSupport.FIRST_ORG;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpOAuthTestSupport.FIRST_SUBJECT;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpOAuthTestSupport.METADATA_PATH;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpOAuthTestSupport.PUBLIC_BASE;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpOAuthTestSupport.token;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import io.quarkus.test.InjectMock;
import io.restassured.response.Response;
import io.restassured.specification.RequestSpecification;
import io.smallrye.mutiny.Uni;
import io.stargate.sgv2.jsonapi.api.model.command.CommandContext;
import io.stargate.sgv2.jsonapi.api.model.command.CommandResult;
import io.stargate.sgv2.jsonapi.api.request.EmbeddingCredentials;
import io.stargate.sgv2.jsonapi.api.request.RequestContext;
import io.stargate.sgv2.jsonapi.api.request.RerankingCredentials;
import io.stargate.sgv2.jsonapi.service.processor.CommandProcessor;
import jakarta.inject.Inject;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.eclipse.microprofile.config.ConfigProvider;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

abstract class McpOAuthRoutingTestBase {
  static final String BROWSER_ORIGIN = "https://client.example.test";

  @InjectMock CommandProcessor commandProcessor;
  @Inject RequestContext injectedContext;

  @Test
  void approvedBrowserOriginCanFollowTheChallengeToPublicMetadata() {
    var challenge = catalogRequest(1).header("Origin", BROWSER_ORIGIN).post(mcpPath());
    assertChallenge(challenge);
    assertThat(challenge.header("Access-Control-Allow-Origin")).isEqualTo(BROWSER_ORIGIN);
    assertThat(challenge.header("Access-Control-Expose-Headers")).contains("WWW-Authenticate");

    for (String path : new String[] {primaryMetadataPath(), METADATA_PATH}) {
      var preflight =
          given()
              .header("Origin", BROWSER_ORIGIN)
              .header("Access-Control-Request-Method", "GET")
              .header("Access-Control-Request-Headers", "mcp-protocol-version")
              .options(path);
      assertThat(preflight.statusCode()).as(path).isEqualTo(204);
      assertThat(preflight.header("Access-Control-Allow-Origin"))
          .as(path)
          .isEqualTo(BROWSER_ORIGIN);
      assertThat(preflight.header("Access-Control-Allow-Methods")).as(path).isEqualTo("GET");
      assertThat(preflight.header("Access-Control-Allow-Headers"))
          .as(path)
          .isEqualTo("MCP-Protocol-Version");
      assertThat(preflight.header("Access-Control-Max-Age")).as(path).isEqualTo("600");
      assertThat(preflight.getHeaders().getValues("Vary")).as(path).contains("Origin");

      var response = given().header("Origin", BROWSER_ORIGIN).get(path);
      assertThat(response.statusCode()).as(path).isEqualTo(200);
      assertThat(response.header("Access-Control-Allow-Origin")).as(path).isEqualTo(BROWSER_ORIGIN);
      assertThat(response.getHeaders().getValues("Vary")).as(path).contains("Origin");
      var metadata = response.jsonPath();

      assertThat(metadata.getString("resource")).as(path).isEqualTo(expectedResource());
      assertThat(metadata.getList("authorization_servers", String.class))
          .as(path)
          .containsExactly(AUTH_SERVER);
      assertThat(metadata.getList("bearer_methods_supported", String.class))
          .as(path)
          .contains("header");
      assertThat(metadata.getList("scopes_supported", String.class))
          .as(path)
          .containsExactly("astra:db:read", "astra:db:write", "astra:db:admin", "astra:db:drop");
    }

    assertThat(given().get(METADATA_PATH + "/v1/other").statusCode()).isEqualTo(404);
    assertThat(
            given()
                .header("Origin", BROWSER_ORIGIN)
                .header("Access-Control-Request-Method", "GET")
                .options(METADATA_PATH + "/v1/other")
                .statusCode())
        .isEqualTo(404);
  }

  @Test
  void publicMetadataDoesNotGrantBrowserAccessToOtherOrigins() {
    var response =
        given().header("Origin", "https://other.example.test").get(primaryMetadataPath());
    assertThat(response.statusCode()).isEqualTo(200);
    assertThat(response.header("Access-Control-Allow-Origin")).isNull();
    assertThat(response.getHeaders().getValues("Vary")).contains("Origin");

    var preflight =
        given()
            .header("Origin", "https://other.example.test")
            .header("Access-Control-Request-Method", "GET")
            .options(primaryMetadataPath());
    assertThat(preflight.statusCode()).isEqualTo(403);
    assertThat(preflight.header("Access-Control-Allow-Origin")).isNull();
    assertThat(preflight.getHeaders().getValues("Vary")).contains("Origin");
  }

  @Test
  void oauthPreflightOmitsLegacyTokenHeaderAndIncludesSessionSupport() {
    var response =
        given()
            .header("Origin", BROWSER_ORIGIN)
            .header("Access-Control-Request-Method", "POST")
            .header("Access-Control-Request-Headers", "authorization, mcp-session-id")
            .options(mcpPath());
    assertThat(response.statusCode()).isEqualTo(204);
    assertThat(response.header("Access-Control-Allow-Origin")).isEqualTo(BROWSER_ORIGIN);
    assertThat(response.header("Access-Control-Allow-Methods")).isEqualTo("POST, DELETE");
    assertThat(response.header("Access-Control-Max-Age")).isEqualTo("600");
    assertThat(response.header("Access-Control-Allow-Headers").split(",\\s*"))
        .contains("Authorization", "Mcp-Session-Id", "x-embedding-api-key", "reranking-api-key")
        .doesNotContain("Token");
  }

  @ParameterizedTest
  @NullSource
  @ValueSource(strings = {"Token", "X-Cassandra-Token"})
  void commandContextReceivesTheVerifiedTokenRatherThanItsSubjectOrLegacyHeaders(String header) {
    String credential = firstToken();
    var observed = captureCredentials();

    var request = providerRequest(1).header("Authorization", "Bearer " + credential);
    if (header != null) {
      request.header(header, "legacy-credential");
    }
    var response = request.post(mcpPath());

    assertResponseComplete(response, 1);
    var context = observed.get();
    assertThat(context.authToken()).isEqualTo(credential);
    assertThat(context.providerAuthToken()).isNull();
    assertThat(context.injectedProviderToken()).isNull();
    assertThat(context.reranking().apiKey()).isEmpty();
    assertThat(context.embedding().authToken()).isEmpty();
    assertThat(response.asString()).doesNotContain(credential, "legacy-credential");
  }

  @ParameterizedTest
  @ValueSource(strings = {"Token", "X-Cassandra-Token"})
  void legacyCredentialsCannotOpenTheSseTransport(String header) {
    var response =
        given()
            // Bound the read if a regression incorrectly admits this streaming request.
            .config(config().httpClient(httpClientConfig().setParam("http.socket.timeout", 5000)))
            .header(header, "legacy-credential")
            .accept("text/event-stream")
            .get(mcpPath() + "/sse");

    assertChallenge(response);
    verifyNoInteractions(commandProcessor);
  }

  @ParameterizedTest
  @ValueSource(strings = {"Token", "X-Cassandra-Token"})
  void legacyCredentialsCannotPostToTheMessageTransport(String header) {
    var response =
        given()
            .header(header, "legacy-credential")
            .contentType("application/json")
            .body(rpcPayload(1, "tools/list", Map.of()))
            .post(mcpPath() + "/messages/synthetic-session-id");

    assertChallenge(response);
    verifyNoInteractions(commandProcessor);
  }

  @ParameterizedTest
  @ValueSource(strings = {"Token", "X-Cassandra-Token"})
  void ordinaryRestCallsRetainLegacyAuthentication(String header) {
    var observed = captureCredentials();
    var response =
        given()
            .contentType("application/json")
            .header(header, "legacy-credential")
            .body(Map.of("findEmbeddingProviders", Map.of()))
            .post("/v1");

    assertThat(response.statusCode()).as(response.asString()).isEqualTo(200);
    assertThat(observed.get().authToken()).isEqualTo(expectedRestCredential());
    assertThat(observed.get().providerAuthToken()).isEqualTo(expectedRestCredential());
    assertThat(observed.get().injectedProviderToken()).isEqualTo(expectedRestCredential());
    assertThat(observed.get().reranking().apiKey()).isEqualTo(expectedRestCredential());
    assertThat(response.asString()).doesNotContain("legacy-credential");
  }

  @Test
  void ordinaryRestCallsDoNotAcceptBearerOnlyAuthentication() {
    var response =
        given()
            .contentType("application/json")
            .header("Authorization", "Bearer " + firstToken())
            .body(Map.of("findEmbeddingProviders", Map.of()))
            .post("/v1");

    assertThat(response.statusCode()).as(response.asString()).isEqualTo(401);
    verifyNoInteractions(commandProcessor);
  }

  record Credentials(
      String authToken,
      String providerAuthToken,
      String injectedProviderToken,
      EmbeddingCredentials embedding,
      RerankingCredentials reranking) {}

  AtomicReference<Credentials> captureCredentials() {
    var observed = new AtomicReference<Credentials>();
    when(commandProcessor.processCommand(any(), any()))
        .thenAnswer(
            invocation -> {
              CommandContext<?> context = invocation.getArgument(0);
              var request = context.requestContext();
              observed.set(
                  new Credentials(
                      request.authToken(),
                      request.providerAuthToken(),
                      injectedContext.providerAuthToken(),
                      request.getEmbeddingCredentials(),
                      request.getRerankingCredentials()));
              return Uni.createFrom()
                  .item(CommandResult.statusOnlyBuilder(context.requestTracing()).build());
            });
    return observed;
  }

  String expectedRestCredential() {
    return "legacy-credential";
  }

  String expectedResource() {
    return PUBLIC_BASE + "/v1/mcp";
  }

  String expectedMetadataUrl() {
    return PUBLIC_BASE + primaryMetadataPath();
  }

  String primaryMetadataPath() {
    return METADATA_PATH + "/v1/mcp";
  }

  String firstToken() {
    return token(FIRST_SUBJECT, FIRST_ORG, "read-role", expectedResource());
  }

  String mcpPath() {
    return ConfigProvider.getConfig().getValue("quarkus.mcp.server.http.root-path", String.class);
  }

  RequestSpecification catalogRequest(int id) {
    return request("tools/list").body(rpcPayload(id, "tools/list", Map.of()));
  }

  RequestSpecification providerRequest(int id) {
    return request("tools/call")
        .header("Mcp-Name", "findEmbeddingProviders")
        .body(McpHttpTestSupport.toolPayload(id, "findEmbeddingProviders", Map.of()));
  }

  void assertChallenge(Response response) {
    assertThat(response.statusCode()).as(response.asString()).isEqualTo(401);
    assertThat(response.header("WWW-Authenticate"))
        .as("HTTP headers: %s; body: %s", response.headers(), response.asString())
        .contains("Bearer", "resource_metadata=\"" + expectedMetadataUrl() + "\"");
  }
}
