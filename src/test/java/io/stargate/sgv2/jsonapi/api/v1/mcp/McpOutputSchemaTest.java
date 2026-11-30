package io.stargate.sgv2.jsonapi.api.v1.mcp;

import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpHttpTestSupport.request;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpHttpTestSupport.rpcPayload;
import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.networknt.schema.JsonSchema;
import com.networknt.schema.JsonSchemaFactory;
import com.networknt.schema.SpecVersion;
import io.quarkus.test.common.http.TestHTTPResource;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import io.stargate.sgv2.jsonapi.testresource.NoGlobalResourcesTestProfile;
import java.net.URI;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Checks the output schemas clients receive from tools/list. */
@QuarkusTest
@TestProfile(NoGlobalResourcesTestProfile.Impl.class)
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class McpOutputSchemaTest {
  private static final ObjectMapper MAPPER = new ObjectMapper();

  /** Output schemas by tool name, for the tools that publish one. */
  private final Map<String, JsonSchema> outputSchemas = new HashMap<>();

  @TestHTTPResource("/v1/mcp")
  URI endpoint;

  @BeforeAll
  void listTools() {
    List<Map<String, Object>> tools =
        request("tools/list")
            .header("Token", "output-schema-test-credential")
            .body(rpcPayload(1, "tools/list", Map.of()))
            .post(endpoint)
            .jsonPath()
            .getList("result.tools");
    var schemas = JsonSchemaFactory.getInstance(SpecVersion.VersionFlag.V202012);
    for (var tool : tools) {
      if (tool.containsKey("outputSchema")) {
        outputSchemas.put(
            (String) tool.get("name"),
            schemas.getSchema(MAPPER.valueToTree(tool.get("outputSchema"))));
      }
    }
  }

  @Test
  void onlyToolsThatReturnDocumentsHaveOutputSchema() {
    assertThat(outputSchemas.keySet())
        .containsExactlyInAnyOrder(
            "find",
            "findAndRerank",
            "findOne",
            "findOneAndDelete",
            "findOneAndReplace",
            "findOneAndUpdate");
  }

  @ParameterizedTest
  @ValueSource(strings = {"findOne", "findOneAndDelete", "findOneAndReplace", "findOneAndUpdate"})
  void singleDocumentResult(String tool) throws Exception {
    assertAccepts(tool, "{\"document\": {\"_id\": \"1\"}}");
    // no document matched
    assertAccepts(tool, "{\"document\": null}");
    assertRejects(tool, "{\"document\": \"not an object\"}");
  }

  @ParameterizedTest
  @ValueSource(strings = {"find", "findAndRerank"})
  void multiDocumentResult(String tool) throws Exception {
    assertAccepts(tool, "{\"documents\": [{\"_id\": \"1\"}], \"nextPageState\": \"next\"}");
    // last page
    assertAccepts(tool, "{\"documents\": [], \"nextPageState\": null}");
    assertRejects(tool, "{\"documents\": \"not an array\"}");
  }

  // NOTE: a failed call returns errors in place of the data, so every schema must allow it
  @ParameterizedTest
  @ValueSource(
      strings = {
        "find",
        "findAndRerank",
        "findOne",
        "findOneAndDelete",
        "findOneAndReplace",
        "findOneAndUpdate"
      })
  void errorResult(String tool) throws Exception {
    assertAccepts(tool, "{\"errors\": [{\"message\": \"failed\"}]}");
  }

  private void assertAccepts(String tool, String result) throws Exception {
    assertThat(outputSchemas.get(tool).validate(MAPPER.readTree(result))).as(tool).isEmpty();
  }

  private void assertRejects(String tool, String result) throws Exception {
    assertThat(outputSchemas.get(tool).validate(MAPPER.readTree(result))).as(tool).isNotEmpty();
  }
}
