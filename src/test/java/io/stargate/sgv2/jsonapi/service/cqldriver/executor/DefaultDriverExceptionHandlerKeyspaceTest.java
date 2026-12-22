package io.stargate.sgv2.jsonapi.service.cqldriver.executor;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import com.datastax.oss.driver.api.core.cql.SimpleStatement;
import com.datastax.oss.driver.api.core.metadata.Node;
import com.datastax.oss.driver.api.core.servererrors.UnauthorizedException;
import io.stargate.sgv2.jsonapi.TestConstants;
import io.stargate.sgv2.jsonapi.exception.APISecurityException;
import org.junit.jupiter.api.Test;

/** Tests for {@link DefaultDriverExceptionHandler} when the command targets a keyspace. */
public class DefaultDriverExceptionHandlerKeyspaceTest {

  @Test
  public void unauthorizedKeyspaceCommandNamesOnlyTheKeyspace() {
    var testConstants = new TestConstants();
    var keyspaceObject = testConstants.KEYSPACE_SCHEMA_OBJECT;
    var keyspaceName = keyspaceObject.identifier().keyspace().asInternal();
    var handler =
        new DefaultDriverExceptionHandler<>(
            keyspaceObject,
            SimpleStatement.newInstance(
                "CREATE TABLE " + keyspaceName + ".mcp_demo_probe (id text PRIMARY KEY)"));

    var handled = handler.maybeHandle(new UnauthorizedException(mock(Node.class), "Unauthorized"));

    assertThat(handled).isInstanceOf(APISecurityException.class);
    assertThat((APISecurityException) handled)
        .hasMessageContaining(
            "The command used the keyspace and table or collection: " + keyspaceName + ".")
        .hasMessageNotContaining(keyspaceName + ".null");
  }
}
