package io.stargate.sgv2.jsonapi.api.v1.mcp;

import static io.stargate.sgv2.jsonapi.api.v1.util.IntegrationTestUtils.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.networknt.schema.JsonSchema;
import com.networknt.schema.JsonSchemaFactory;
import com.networknt.schema.SpecVersion;
import io.quarkiverse.mcp.server.MetaKey;
import io.quarkiverse.mcp.server.ToolResponse;
import io.quarkiverse.mcp.server.test.McpAssured;
import io.quarkiverse.mcp.server.test.McpAssured.McpStreamableTestClient;
import io.stargate.sgv2.jsonapi.api.model.command.CommandName;
import io.stargate.sgv2.jsonapi.config.constants.HttpConstants;
import io.vertx.core.MultiMap;
import io.vertx.core.json.Json;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import java.net.URI;
import java.time.Duration;
import java.util.Base64;
import java.util.HashMap;
import java.util.Map;
import java.util.function.Consumer;
import org.apache.commons.lang3.RandomStringUtils;
import org.awaitility.Awaitility;
import org.eclipse.microprofile.config.ConfigProvider;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.TestInstance;

/**
 * Abstract base class for MCP integration tests. Provides a shared MCP client instance,
 * authentication, and utility methods for invoking MCP tools via the Streamable HTTP transport.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
public abstract class McpIntegrationTestBase {

  protected static final String MCP_PATH = "/v1/mcp";

  private static final ObjectMapper MAPPER = new ObjectMapper();

  /** MCP Assured cannot automatically resolve the URI (like Rest Assured) */
  protected static final String MCP_HOSTNAME = "http://localhost:";

  /** Test keyspace name, with a random suffix for isolation. */
  protected final String keyspaceName =
      "mcp_ks_" + RandomStringUtils.insecure().nextAlphanumeric(8).toLowerCase();

  /** Test collection name, with a random suffix for isolation. */
  protected final String collectionName =
      "mcp_col_" + RandomStringUtils.insecure().nextAlphanumeric(8).toLowerCase();

  /** Test table name, with a random suffix for isolation. */
  protected final String tableName =
      "mcp_tab_" + RandomStringUtils.insecure().nextAlphanumeric(8).toLowerCase();

  /** Shared MCP client instance, connected once per test class. */
  protected McpStreamableTestClient mcpClient;

  /** Output schemas by tool name, for the tools that publish one. */
  private final Map<String, JsonSchema> outputSchemas = new HashMap<>();

  /**
   * Initializes the shared MCP client before all tests in the class. Connects to the local test
   * server using Streamable HTTP transport with authentication headers.
   */
  @BeforeAll
  void setUpMcpClient() {
    // Extend the default Awaitility timeout from 10 to 30 seconds since some operations (e.g.
    // createCollection) sometimes take longer than 10 seconds
    Awaitility.setDefaultTimeout(Duration.ofSeconds(30));

    mcpClient =
        McpAssured.newStreamableClient()
            .setBaseUri(URI.create(MCP_HOSTNAME + getTestPort()))
            .setMcpPath(MCP_PATH)
            .setAdditionalHeaders(msg -> authHeaders())
            .build()
            .connect();

    var schemas = JsonSchemaFactory.getInstance(SpecVersion.VersionFlag.V202012);
    mcpClient
        .when()
        .toolsList(
            page -> {
              for (var tool : page.tools()) {
                if (tool.outputSchema() != null) {
                  outputSchemas.put(
                      tool.name(), schemas.getSchema(toJsonNode(tool.outputSchema())));
                }
              }
            })
        .thenAssertResults();
  }

  /** Disconnects and releases the shared MCP client after all tests in the class have run. */
  @AfterAll
  void tearDownMcpClient() {
    if (mcpClient != null) {
      mcpClient.disconnect();
      mcpClient = null;
    }
  }

  protected int getTestPort() {
    try {
      return ConfigProvider.getConfig().getValue("quarkus.http.test-port", Integer.class);
    } catch (Exception e) {
      return Integer.parseInt(System.getProperty("quarkus.http.test-port"));
    }
  }

  /** Build authentication headers matching the Token header format used by the REST API. */
  protected MultiMap authHeaders() {
    String credential =
        "Cassandra:"
            + Base64.getEncoder().encodeToString(getCassandraUsername().getBytes())
            + ":"
            + Base64.getEncoder().encodeToString(getCassandraPassword().getBytes());
    return MultiMap.caseInsensitiveMultiMap()
        .add(HttpConstants.AUTHENTICATION_TOKEN_HEADER_NAME, credential);
  }

  /** Create a keyspace via the MCP createKeyspace tool. */
  protected void createKeyspace(String keyspace) {
    callToolAndAssert("createKeyspace", Map.of("name", keyspace), assertStatusOnlyOk());
  }

  /** Drop a keyspace via the MCP dropKeyspace tool. */
  protected void dropKeyspace(String keyspace) {
    callToolAndAssert("dropKeyspace", Map.of("name", keyspace), assertStatusOnlyOk());
  }

  /** Create a collection via the MCP createCollection tool. */
  protected void createCollection(
      String keyspace, String collection, Map<String, Object> collectionOptions) {
    callToolAndAssert(
        CommandName.Names.CREATE_COLLECTION,
        Map.of("keyspace", keyspace, "collection", collection, "options", collectionOptions),
        assertStatusOnlyOk());
  }

  /** Delete a collection via the MCP deleteCollection tool */
  protected void deleteCollection(String keyspace, String collection) {
    callToolAndAssert(
        CommandName.Names.DELETE_COLLECTION,
        Map.of("keyspace", keyspace, "collection", collection),
        response -> assertStatusOnlyOk());
  }

  protected void createTable(String keyspace, String table, Map<String, Object> tableDefinition) {
    callToolAndAssert(
        CommandName.Names.CREATE_TABLE,
        Map.of("keyspace", keyspace, "table", table, "definition", tableDefinition),
        assertStatusOnlyOk());
  }

  protected void dropTable(String keyspace, String table) {
    callToolAndAssert(
        CommandName.Names.DROP_TABLE,
        Map.of("keyspace", keyspace, "table", table),
        assertStatusOnlyOk());
  }

  /**
   * Assert that the response is a successful status-only (ok:1) response with no error, no
   * structured content, and no text content.
   */
  protected Consumer<ToolResponse> assertStatusOnlyOk() {
    return response -> {
      assertFalse(response.isError());
      assertNotNull(response._meta());
      assertNull(response.structuredContent());
      assertThat(response.content()).isEmpty();

      var status = (JsonObject) response._meta().get(MetaKey.of("status"));
      assertNotNull(status, "Status should not be null");
      assertEquals(1, status.getInteger("ok"), "Status should contain ok:1");
    };
  }

  /**
   * Assert status only response structure is valid, then apply additional assertions on the status
   * JsonObject extracted from _meta.
   *
   * @param statusAssertions additional assertions to run on the status JsonObject
   */
  protected Consumer<ToolResponse> assertStatusOnlyWithJson(Consumer<JsonObject> statusAssertions) {
    return response -> {
      assertFalse(response.isError());
      assertNotNull(response._meta());
      assertNull(response.structuredContent());
      assertThat(response.content()).isEmpty();

      var status = (JsonObject) response._meta().get(MetaKey.of("status"));
      assertNotNull(status, "Status should not be null");
      statusAssertions.accept(status);
    };
  }

  private static void assertServerInfoOnly(ToolResponse response) {
    assertThat(response._meta()).containsOnlyKeys(MetaKey.SERVER_INFO);
    var serverInfo = (JsonObject) response._meta().get(MetaKey.SERVER_INFO);
    assertThat(serverInfo.getString("name")).isEqualTo("Stargate DATA API");
    assertThat(serverInfo.getString("version"))
        .isEqualTo(
            ConfigProvider.getConfig().getValue("quarkus.application.version", String.class));
  }

  /**
   * Assert that an error response has server metadata and an empty content field. Then apply
   * additional assertions to the error JsonArray extracted from structuredContent.
   *
   * @param errorsAssertions additional assertions to run on the error JsonArray
   */
  protected Consumer<ToolResponse> assertErrorOnly(Consumer<JsonArray> errorsAssertions) {
    return response -> {
      assertThat(response.content()).isEmpty();
      assertServerInfoOnly(response);
      assertTrue(response.isError());
      assertThat(response.structuredContent()).isNotNull();

      var errors = (JsonObject) response.structuredContent();
      assertTrue(errors.containsKey("errors"));
      var errorsArray = errors.getJsonArray("errors");
      assertThat(errorsArray).isNotEmpty();
      errorsAssertions.accept(errorsArray);
    };
  }

  /**
   * Assert that a data response has server metadata, an empty content field, and no error. Then
   * apply additional assertions to the data held in structuredContent.
   *
   * @param dataAssertions additional assertions to run on the data JsonObject
   */
  protected Consumer<ToolResponse> assertDataOnly(Consumer<JsonObject> dataAssertions) {
    return response -> {
      assertFalse(response.isError());
      assertThat(response.content()).isEmpty();
      assertServerInfoOnly(response);
      assertNotNull(response.structuredContent());

      var data = (JsonObject) response.structuredContent();
      dataAssertions.accept(data);
    };
  }

  /**
   * Assert data and status response is valid (no content and error), then apply additional
   * assertions on the structuredContent holds the data and meta_ contains the status.
   *
   * @param dataAssertions additional assertions to run on the data JsonObject
   * @param statusAssertions additional assertions to run on the status JsonObject
   */
  protected Consumer<ToolResponse> assertDataAndStatus(
      Consumer<JsonObject> dataAssertions, Consumer<JsonObject> statusAssertions) {
    return response -> {
      assertFalse(response.isError());
      assertThat(response.content()).isEmpty();
      assertNotNull(response._meta());
      assertNotNull(response.structuredContent());

      var data = (JsonObject) response.structuredContent();
      dataAssertions.accept(data);
      var status = (JsonObject) response._meta().get(MetaKey.of("status"));
      statusAssertions.accept(status);
    };
  }

  /**
   * Execute an MCP tool call and assert the response using the shared client.
   *
   * @param toolName the MCP tool name to invoke
   * @param args the tool arguments
   * @param assertFn assertion function for the ToolResponse
   */
  protected void callToolAndAssert(
      String toolName, Map<String, Object> args, Consumer<ToolResponse> assertFn) {
    mcpClient
        .when()
        .toolsCall(
            toolName,
            args,
            response -> {
              assertMatchesOutputSchema(toolName, response);
              assertFn.accept(response);
            })
        .thenAssertResults();
  }

  /** Every result of a tool that publishes an output schema must match it, errors included. */
  private void assertMatchesOutputSchema(String toolName, ToolResponse response) {
    var schema = outputSchemas.get(toolName);
    if (schema != null) {
      assertThat(schema.validate(toJsonNode(response.structuredContent())))
          .as("%s result against its output schema", toolName)
          .isEmpty();
    }
  }

  private static JsonNode toJsonNode(Object json) {
    return assertDoesNotThrow(() -> MAPPER.readTree(Json.encode(json)));
  }
}
