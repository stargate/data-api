package io.stargate.sgv2.jsonapi.api.v1.mcp;

import static io.restassured.RestAssured.given;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpHttpTestSupport.CURRENT_PROTOCOL_VERSION;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpHttpTestSupport.SERVER_INFO;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpHttpTestSupport.assertResponseComplete;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpHttpTestSupport.assertRpcError;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpHttpTestSupport.bareRequest;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpHttpTestSupport.notificationPayload;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpHttpTestSupport.request;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpHttpTestSupport.requestMeta;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpHttpTestSupport.rpcPayload;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpHttpTestSupport.toolPayload;
import static org.assertj.core.api.Assertions.assertThat;

import io.quarkiverse.mcp.server.McpServer;
import io.quarkiverse.mcp.server.ToolManager;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import io.restassured.response.Response;
import io.restassured.specification.RequestSpecification;
import io.stargate.sgv2.jsonapi.testresource.NoGlobalResourcesTestProfile;
import io.vertx.core.json.JsonObject;
import jakarta.inject.Inject;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Exercises the HTTP wire contract without a client that might initialize a session for us.
 *
 * <p>Expected statuses and codes follow the 2026-07-28 Streamable HTTP transport, versioning and
 * caching sections of the MCP specification. No test here executes a tool. Other tests in this JVM
 * reset the shared TenantFactory, so a tool result would depend on test order. Completed tool
 * results are checked over raw HTTP in the MCP integration tests instead.
 */
@QuarkusTest
@TestProfile(McpProtocolTest.Profile.class)
class McpProtocolTest {
  private static final String MCP_PATH = "/v1/mcp";
  private static final String MEMORY_PATH = "/v1/mcp/memory";
  private static final String MEM0_PATH = "/v1/mcp/common/mem0";
  private static final String SUPERMEMORY_PATH = "/v1/mcp/common/supermemory";
  private static final String MNEMOVERSE_PATH = "/v1/mcp/common/mnemoverse";
  private static final List<String> SUPPORTED_VERSIONS =
      List.of(CURRENT_PROTOCOL_VERSION, "2025-11-25", "2025-06-18");
  private static final int TOOLS_PER_PAGE = 12;
  private static final int HEADER_MISMATCH = -32020;
  private static final int UNSUPPORTED_PROTOCOL_VERSION = -32022;
  private static final int METHOD_NOT_FOUND = -32601;
  private static final int INVALID_PARAMS = -32602;
  private static final int PARSE_ERROR = -32700;

  @Inject ToolManager toolManager;

  // Header auth checks only that a token is present. Database requests validate it, but these
  // requests never reach the database.
  private static RequestSpecification authorized(RequestSpecification spec) {
    return spec.header("Token", "protocol-test-credential");
  }

  private static RequestSpecification authorized(String method) {
    return authorized(request(method));
  }

  @Test
  void listsToolsWithoutInitializationOrSession() {
    // Each POST is independent. clientInfo, discovery and initialization are deliberately absent.
    for (int id = 1; id <= 2; id++) {
      var response =
          authorized("tools/list").body(rpcPayload(id, "tools/list", Map.of())).post(MCP_PATH);
      assertResponseComplete(response, id);
      assertThat(response.header("Mcp-Session-Id")).isNull();
      assertThat(response.jsonPath().getList("result.tools.name")).isNotEmpty();
    }
  }

  @Test
  void discoverAdvertisesOnlyTheSupportedRevisions() {
    var response =
        authorized("server/discover")
            .body(rpcPayload(1, "server/discover", Map.of()))
            .post(MCP_PATH);

    var result = assertResponseComplete(response, 1);
    assertThat(result.getJsonArray("supportedVersions").getList())
        .containsExactlyInAnyOrderElementsOf(SUPPORTED_VERSIONS);
    assertPrivateAndImmediatelyStale(result);
    assertThat(result.getJsonObject("_meta").getJsonObject(SERVER_INFO).getString("name"))
        .isEqualTo("Stargate DATA API");

    // quarkus-mcp-server 2.1.0.Beta1 always adds "logging", so it is not asserted here. Tool
    // listChanged is checked against the packaged server in GeneralCommandToolsMcpIntegrationTest,
    // because a test class here that injects ToolManager makes the framework advertise it.
    var capabilities = result.getJsonObject("capabilities");
    assertThat(capabilities.fieldNames())
        .contains("tools")
        .doesNotContain("prompts", "resources", "completions", "extensions", "tasks");
  }

  @Test
  void toolsListCarriesCacheHintsAndServerInfo() {
    var response =
        authorized("tools/list").body(rpcPayload(1, "tools/list", Map.of())).post(MCP_PATH);

    var result = assertResponseComplete(response, 1);
    assertPrivateAndImmediatelyStale(result);
    assertThat(result.getJsonObject("_meta").getJsonObject(SERVER_INFO).getString("name"))
        .isEqualTo("Stargate DATA API");
  }

  @Test
  void listsEveryRegisteredToolInOrderAcrossPages() {
    var names = new ArrayList<String>();
    // Only the default server's tools are listed here. The memory server and the framework
    // servers list theirs at their own endpoints.
    toolManager.forEach(
        tool -> {
          if (tool.serverNames().contains(McpServer.DEFAULT)) {
            names.add(tool.name());
          }
        });
    assertThat(names).hasSizeGreaterThan(2 * TOOLS_PER_PAGE);

    assertToolPages(names);
    // A new listing starts from the same first page and follows the same order.
    assertToolPages(names);
  }

  private void assertToolPages(List<String> names) {
    String cursor = null;
    for (int offset = 0; offset < names.size(); offset += TOOLS_PER_PAGE) {
      var params =
          cursor == null ? Map.<String, Object>of() : Map.<String, Object>of("cursor", cursor);
      var response =
          authorized("tools/list").body(rpcPayload(1, "tools/list", params)).post(MCP_PATH);
      var result = assertResponseComplete(response, 1);
      int end = Math.min(offset + TOOLS_PER_PAGE, names.size());
      assertThat(result.getJsonArray("tools"))
          .extracting(tool -> ((JsonObject) tool).getString("name"))
          .containsExactlyElementsOf(names.subList(offset, end));

      var nextCursor = result.getString("nextCursor");
      if (end < names.size()) {
        assertThat(nextCursor).isNotBlank().isNotEqualTo(cursor);
      } else {
        assertThat(nextCursor).isNull();
      }
      cursor = nextCursor;
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"2024-11-05", "2025-03-26", "2099-01-01"})
  void rejectsUnsupportedRevisions(String version) {
    var response =
        authorized(bareRequest())
            .header("MCP-Protocol-Version", version)
            .header("Mcp-Method", "tools/list")
            .body(rpcPayload(1, "tools/list", Map.of(), requestMeta(version)))
            .post(MCP_PATH);

    var error = assertRpcError(response, 400, UNSUPPORTED_PROTOCOL_VERSION);
    assertThat(error.getJsonObject("data").getJsonArray("supported").getList())
        .containsExactlyInAnyOrderElementsOf(SUPPORTED_VERSIONS);
    assertThat(error.getJsonObject("data").getString("requested")).isEqualTo(version);
  }

  @Test
  void rejectsMissingProtocolVersionHeader() {
    var response =
        authorized(bareRequest())
            .header("Mcp-Method", "tools/list")
            .body(rpcPayload(1, "tools/list", Map.of()))
            .post(MCP_PATH);

    assertRpcError(response, 400, HEADER_MISMATCH);
  }

  @Test
  void rejectsProtocolVersionHeaderThatDiffersFromMeta() {
    var response =
        authorized("tools/list")
            .body(rpcPayload(1, "tools/list", Map.of(), requestMeta("2025-11-25")))
            .post(MCP_PATH);

    assertRpcError(response, 400, HEADER_MISMATCH);
  }

  @Test
  void rejectsMissingMcpMethodHeader() {
    var response =
        authorized(bareRequest())
            .header("MCP-Protocol-Version", CURRENT_PROTOCOL_VERSION)
            .body(rpcPayload(1, "tools/list", Map.of()))
            .post(MCP_PATH);

    assertRpcError(response, 400, HEADER_MISMATCH);
  }

  @Test
  void rejectsMcpMethodHeaderThatDiffersFromBody() {
    var response =
        authorized("server/discover").body(rpcPayload(1, "tools/list", Map.of())).post(MCP_PATH);

    assertRpcError(response, 400, HEADER_MISMATCH);
  }

  @Test
  void rejectsToolCallWithoutMcpName() {
    var response =
        authorized("tools/call").body(toolPayload(1, "findKeyspaces", Map.of())).post(MCP_PATH);

    assertRpcError(response, 400, HEADER_MISMATCH);
  }

  @Test
  void rejectsMcpNameThatDiffersFromBody() {
    var response =
        authorized("tools/call")
            .header("Mcp-Name", "findCollections")
            .body(toolPayload(1, "findKeyspaces", Map.of()))
            .post(MCP_PATH);

    assertRpcError(response, 400, HEADER_MISMATCH);
  }

  @Test
  void acceptsHeaderNamesInAnyCase() {
    var response =
        authorized(bareRequest())
            .header("mcp-protocol-version", CURRENT_PROTOCOL_VERSION)
            .header("MCP-METHOD", "tools/list")
            .body(rpcPayload(1, "tools/list", Map.of()))
            .post(MCP_PATH);

    assertResponseComplete(response, 1);
  }

  @Test
  void rejectsRequestWithoutMeta() {
    var response =
        authorized("tools/list").body(rpcPayload(1, "tools/list", Map.of(), null)).post(MCP_PATH);

    assertRpcError(response, 400, INVALID_PARAMS);
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "io.modelcontextprotocol/protocolVersion",
        "io.modelcontextprotocol/clientCapabilities"
      })
  void rejectsMetaWithoutRequiredField(String field) {
    var meta = new HashMap<>(requestMeta(CURRENT_PROTOCOL_VERSION));
    meta.remove(field);
    var response =
        authorized("tools/list").body(rpcPayload(1, "tools/list", Map.of(), meta)).post(MCP_PATH);

    assertRpcError(response, 400, INVALID_PARAMS);
  }

  @Test
  void rejectsClientInfoThatIsNotAnObject() {
    var meta = new HashMap<>(requestMeta(CURRENT_PROTOCOL_VERSION));
    meta.put("io.modelcontextprotocol/clientInfo", "protocol-test");
    var response =
        authorized("tools/list").body(rpcPayload(1, "tools/list", Map.of(), meta)).post(MCP_PATH);

    assertRpcError(response, 400, INVALID_PARAMS);
  }

  @Test
  void rejectsInitializeWithoutCreatingSession() {
    var params =
        Map.<String, Object>of(
            "protocolVersion",
            CURRENT_PROTOCOL_VERSION,
            "capabilities",
            Map.of(),
            "clientInfo",
            Map.of("name", "protocol-test", "version", "1"));
    var response =
        authorized("initialize").body(rpcPayload(1, "initialize", params)).post(MCP_PATH);

    assertRpcError(response, 404, METHOD_NOT_FOUND);
    assertThat(response.header("Mcp-Session-Id")).isNull();
  }

  @ParameterizedTest
  @ValueSource(strings = {"2025-06-18", "2025-11-25"})
  void olderClientInitializesAndListsTools(String version) {
    var response = initializeOlderClient(MCP_PATH, version);

    assertThat(response.statusCode()).as(response.asString()).isEqualTo(200);
    assertThat(response.jsonPath().getString("result.protocolVersion")).isEqualTo(version);
    var sessionId = response.header("Mcp-Session-Id");
    assertThat(sessionId).isNotBlank();

    var initialized =
        olderRequest(version, sessionId)
            .body(Map.of("jsonrpc", "2.0", "method", "notifications/initialized"))
            .post(MCP_PATH);
    assertThat(initialized.statusCode()).isEqualTo(202);
    assertListsTools(olderRequest(version, sessionId));
  }

  @ParameterizedTest
  @ValueSource(strings = {"2025-06-18", "2025-11-25"})
  void olderClientCanReachAnInstanceThatDoesNotKnowItsSession(String version) {
    assertListsTools(olderRequest(version, "session-from-another-instance"));
    assertListsTools(authorized(bareRequest()).header("MCP-Protocol-Version", version));
  }

  /** Each memory endpoint is a separate MCP server, which does not inherit these settings. */
  @ParameterizedTest
  @CsvSource({
    MEMORY_PATH + ",2025-06-18,search_memory",
    MEMORY_PATH + ",2025-11-25,search_memory",
    MEM0_PATH + ",2025-06-18,search_memories",
    MEM0_PATH + ",2025-11-25,search_memories",
    SUPERMEMORY_PATH + ",2025-06-18,search_memory",
    SUPERMEMORY_PATH + ",2025-11-25,search_memory",
    MNEMOVERSE_PATH + ",2025-06-18,memory_read",
    MNEMOVERSE_PATH + ",2025-11-25,memory_read"
  })
  void olderClientCanUseTheMemoryEndpoints(String path, String version, String tool) {
    var response = initializeOlderClient(path, version);
    assertThat(response.statusCode()).as(response.asString()).isEqualTo(200);
    assertThat(response.jsonPath().getString("result.protocolVersion")).isEqualTo(version);

    for (var sessionId :
        List.of(response.header("Mcp-Session-Id"), "session-from-another-instance")) {
      var tools =
          olderRequest(version, sessionId)
              .body(rpcPayload(2, "tools/list", Map.of(), null))
              .post(path);
      assertThat(tools.statusCode()).as(tools.asString()).isEqualTo(200);
      assertThat(tools.jsonPath().getList("result.tools.name")).contains(tool);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {MCP_PATH, MEMORY_PATH, MEM0_PATH, SUPERMEMORY_PATH, MNEMOVERSE_PATH})
  void rejectsInitializeWithAnUnsupportedRevision(String path) {
    var response = initializeOlderClient(path, "2025-03-26");

    assertRpcError(response, 400, UNSUPPORTED_PROTOCOL_VERSION);
    assertThat(response.header("Mcp-Session-Id")).isNull();
  }

  /** An older client sends initialize with no MCP-Protocol-Version header or _meta. */
  private static Response initializeOlderClient(String path, String version) {
    var params =
        Map.<String, Object>of(
            "protocolVersion",
            version,
            "capabilities",
            Map.of(),
            "clientInfo",
            Map.of("name", "protocol-test", "version", "1"));
    return authorized(bareRequest()).body(rpcPayload(1, "initialize", params, null)).post(path);
  }

  private static RequestSpecification olderRequest(String version, String sessionId) {
    return authorized(bareRequest())
        .header("MCP-Protocol-Version", version)
        .header("Mcp-Session-Id", sessionId);
  }

  private static void assertListsTools(RequestSpecification request) {
    var response = request.body(rpcPayload(2, "tools/list", Map.of(), null)).post(MCP_PATH);
    assertThat(response.statusCode()).as(response.asString()).isEqualTo(200);
    assertThat(response.jsonPath().getList("result.tools.name")).hasSize(TOOLS_PER_PAGE);
  }

  @ParameterizedTest
  @ValueSource(strings = {"ping", "logging/setLevel", "no/such/method"})
  void rejectsRemovedAndUnknownMethods(String method) {
    var params =
        method.equals("logging/setLevel")
            ? Map.<String, Object>of("level", "debug")
            : Map.<String, Object>of();
    var response = authorized(method).body(rpcPayload(1, method, params)).post(MCP_PATH);

    assertRpcError(response, 404, METHOD_NOT_FOUND);
  }

  @ParameterizedTest
  @ValueSource(strings = {"notifications/initialized", "notifications/roots/list_changed"})
  void rejectsRemovedNotifications(String method) {
    var response = authorized(method).body(notificationPayload(method)).post(MCP_PATH);

    assertRpcError(response, 404, METHOD_NOT_FOUND);
  }

  @Test
  void rejectsUnknownTool() {
    var response =
        authorized("tools/call")
            .header("Mcp-Name", "noSuchTool")
            .body(toolPayload(1, "noSuchTool", Map.of()))
            .post(MCP_PATH);

    assertThat(new JsonObject(response.asString()).getJsonObject("error").getInteger("code"))
        .isEqualTo(INVALID_PARAMS);
  }

  @Test
  void reportsMalformedJsonAsParseError() {
    var response = authorized("tools/list").body("{not json").post(MCP_PATH);

    // The HTTP status is not asserted. The framework answers 200, and the transport section does
    // not name a status for a malformed request body.
    var error = new JsonObject(response.asString()).getJsonObject("error");
    assertThat(error.getInteger("code")).isEqualTo(PARSE_ERROR);
  }

  @Test
  void ignoresObsoleteSessionAndResumptionHeaders() {
    var response =
        authorized("tools/list")
            .header("Mcp-Session-Id", "obsolete-session")
            .header("Last-Event-ID", "42")
            .body(rpcPayload(1, "tools/list", Map.of()))
            .post(MCP_PATH);

    assertResponseComplete(response, 1);
    assertThat(response.contentType()).startsWith("application/json");
    assertThat(response.header("Mcp-Session-Id")).isNull();
  }

  @ParameterizedTest
  @ValueSource(strings = {"GET", "DELETE"})
  void rejectsNonPostMethodsOnTheEndpoint(String httpMethod) {
    var response =
        authorized(given())
            .header("MCP-Protocol-Version", CURRENT_PROTOCOL_VERSION)
            .request(httpMethod, MCP_PATH);

    assertThat(response.statusCode()).isEqualTo(405);
  }

  @ParameterizedTest
  @ValueSource(strings = {"GET", "DELETE"})
  void reportsAnUnknownSessionToOlderClients(String httpMethod) {
    var response =
        olderRequest("2025-06-18", "session-from-another-instance").request(httpMethod, MCP_PATH);

    assertThat(response.statusCode()).isEqualTo(404);
  }

  @ParameterizedTest
  @ValueSource(strings = {MCP_PATH, MEMORY_PATH, MEM0_PATH, SUPERMEMORY_PATH, MNEMOVERSE_PATH})
  void legacyHttpSseRoutesAreRemoved(String path) {
    assertThat(authorized(given()).get(path + "/sse").statusCode()).isEqualTo(404);
    assertThat(
            authorized(given())
                .contentType("application/json")
                .body("{}")
                .post(path + "/messages/obsolete-session")
                .statusCode())
        .isEqualTo(404);
  }

  private static void assertPrivateAndImmediatelyStale(JsonObject result) {
    // ttlMs must be an integer, not a decimal or string.
    assertThat(result.getValue("ttlMs")).isInstanceOf(Integer.class).isEqualTo(0);
    assertThat(result.getString("cacheScope")).isEqualTo("private");
  }

  public static class Profile implements NoGlobalResourcesTestProfile {
    @Override
    public Map<String, String> getConfigOverrides() {
      return Map.of(
          "quarkus.mcp.server.tools.page-size",
          Integer.toString(TOOLS_PER_PAGE),
          McpMemoryEndpoints.FRAMEWORKS,
          "mem0,supermemory,mnemoverse");
    }
  }
}
