package io.stargate.sgv2.jsonapi.service.schema;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.datastax.oss.driver.api.core.CqlIdentifier;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.smallrye.mutiny.helpers.test.UniAssertSubscriber;
import io.stargate.sgv2.jsonapi.api.request.RequestContext;
import io.stargate.sgv2.jsonapi.service.cqldriver.executor.IndexUsage;
import io.stargate.sgv2.jsonapi.service.cqldriver.executor.VectorConfig;
import io.stargate.sgv2.jsonapi.service.schema.tables.TableBasedSchemaObject;
import io.stargate.sgv2.jsonapi.util.CacheTestsBase;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;

/** Unit tests for {@link SchemaObjectCache#getTableBased}. */
public class SchemaObjectCacheTests extends CacheTestsBase {

  private final CqlIdentifier KEYSPACE = TEST_CONSTANTS.TABLE_IDENTIFIER.keyspace();
  private final CqlIdentifier OBJECT_NAME = TEST_CONSTANTS.TABLE_IDENTIFIER.table();

  private final UnscopedSchemaObjectIdentifier UNSCOPED_NAME =
      new UnscopedSchemaObjectIdentifier.DefaultKeyspaceScopedName(KEYSPACE, OBJECT_NAME);

  private final SchemaObjectIdentifier COLLECTION_IDENTIFIER =
      SchemaObjectIdentifier.forCollection(TEST_CONSTANTS.TENANT, KEYSPACE, OBJECT_NAME);

  private final SchemaObjectIdentifier TABLE_IDENTIFIER =
      SchemaObjectIdentifier.forTable(TEST_CONSTANTS.TENANT, KEYSPACE, OBJECT_NAME);

  @Test
  public void concurrentCollectionLookupDoesNotBlockWhileLoadIsPending() throws Exception {
    var fixture = newFixture();
    var collectionObject = new TestTableBasedSchemaObject(COLLECTION_IDENTIFIER);
    var collectionLoad = new CompletableFuture<SchemaObject>();
    when(fixture.factory.apply(any(), eq(COLLECTION_IDENTIFIER), eq(false)))
        .thenReturn(collectionLoad);

    var firstRequest = subscribeTableBased(fixture, fixture.requestContext1);
    var secondRequest =
        runWithoutBlocking(
            () -> subscribeTableBased(fixture, fixture.requestContext2), collectionLoad);

    verify(fixture.factory, times(1)).apply(any(), eq(COLLECTION_IDENTIFIER), eq(false));

    collectionLoad.complete(collectionObject);

    assertThat(firstRequest.assertCompleted().getItem()).isSameAs(collectionObject);
    assertThat(secondRequest.assertCompleted().getItem()).isSameAs(collectionObject);
  }

  @Test
  public void concurrentTableLookupRecoversFromTypeMismatch() throws Exception {
    var fixture = newFixture();
    var tableObject = new TestTableBasedSchemaObject(TABLE_IDENTIFIER);
    var collectionLoad = new CompletableFuture<SchemaObject>();
    var tableLoad = new CompletableFuture<SchemaObject>();

    when(fixture.factory.apply(any(), eq(COLLECTION_IDENTIFIER), eq(false)))
        .thenReturn(collectionLoad);
    when(fixture.factory.apply(any(), eq(TABLE_IDENTIFIER), eq(false))).thenReturn(tableLoad);

    var firstRequest = subscribeTableBased(fixture, fixture.requestContext1);
    var secondRequest =
        runWithoutBlocking(
            () -> subscribeTableBased(fixture, fixture.requestContext2), collectionLoad);

    collectionLoad.completeExceptionally(
        new SchemaObjectFactory.SchemaObjectTypeMismatchException(
            SchemaObjectType.COLLECTION, SchemaObjectType.TABLE));
    tableLoad.complete(tableObject);

    assertThat(firstRequest.assertCompleted().getItem()).isSameAs(tableObject);
    assertThat(secondRequest.assertCompleted().getItem()).isSameAs(tableObject);
    verify(fixture.factory, times(1)).apply(any(), eq(TABLE_IDENTIFIER), eq(false));
  }

  @Test
  public void concurrentFailedLookupPropagatesThroughUni() throws Exception {
    var fixture = newFixture();
    var collectionLoad = new CompletableFuture<SchemaObject>();
    when(fixture.factory.apply(any(), eq(COLLECTION_IDENTIFIER), eq(false)))
        .thenReturn(collectionLoad);

    var firstRequest = subscribeTableBased(fixture, fixture.requestContext1);
    var secondRequest =
        runWithoutBlocking(
            () -> subscribeTableBased(fixture, fixture.requestContext2), collectionLoad);

    collectionLoad.completeExceptionally(new RuntimeException("schema load failed"));

    firstRequest.assertFailedWith(RuntimeException.class, "schema load failed");
    secondRequest.assertFailedWith(RuntimeException.class, "schema load failed");
  }

  @Test
  public void cachedCollectionHitReturnsWithoutProbingTableKey() {
    var fixture = newFixture();
    var collectionObject = new TestTableBasedSchemaObject(COLLECTION_IDENTIFIER);
    when(fixture.factory.apply(any(), eq(COLLECTION_IDENTIFIER), eq(false)))
        .thenReturn(CompletableFuture.completedFuture(collectionObject));

    var firstResult =
        fixture
            .cache
            .getTableBased(fixture.requestContext1, UNSCOPED_NAME, TEST_CONSTANTS.USER_AGENT, false)
            .await()
            .indefinitely();
    assertThat(firstResult).isSameAs(collectionObject);
    fixture.cache.cleanUp();

    var hitsBefore = cacheGetCount(fixture, "hit");
    var missesBefore = cacheGetCount(fixture, "miss");

    var secondResult =
        fixture
            .cache
            .getTableBased(fixture.requestContext2, UNSCOPED_NAME, TEST_CONSTANTS.USER_AGENT, false)
            .await()
            .indefinitely();
    fixture.cache.cleanUp();

    assertThat(secondResult).isSameAs(collectionObject);
    verify(fixture.factory, times(1)).apply(any(), eq(COLLECTION_IDENTIFIER), eq(false));
    assertThat(cacheGetCount(fixture, "hit"))
        .as("Cached collection hit performs a single cache lookup")
        .isEqualTo(hitsBefore + 1.0);
    assertThat(cacheGetCount(fixture, "miss"))
        .as("Cached collection hit does not probe the table key")
        .isEqualTo(missesBefore);
  }

  private UniAssertSubscriber<? extends TableBasedSchemaObject> subscribeTableBased(
      Fixture fixture, RequestContext requestContext) {
    return fixture
        .cache
        .getTableBased(requestContext, UNSCOPED_NAME, TEST_CONSTANTS.USER_AGENT, false)
        .subscribe()
        .withSubscriber(UniAssertSubscriber.create());
  }

  private static <T> T runWithoutBlocking(
      Supplier<T> action, CompletableFuture<?> pendingLoadToReleaseOnFailure) throws Exception {
    var callerClassLoader = Thread.currentThread().getContextClassLoader();
    var executor =
        Executors.newSingleThreadExecutor(
            runnable -> {
              var thread = new Thread(runnable, "schema-cache-lookup-test");
              thread.setDaemon(true);
              thread.setContextClassLoader(callerClassLoader);
              return thread;
            });
    try {
      return executor.submit(action::get).get(2, TimeUnit.SECONDS);
    } catch (TimeoutException e) {
      pendingLoadToReleaseOnFailure.cancel(false);
      throw new AssertionError("Lookup blocked while schema load was pending", e);
    } finally {
      executor.shutdownNow();
    }
  }

  private static double cacheGetCount(Fixture fixture, String result) {
    return fixture.meterRegistry.get("cache.gets").tag("result", result).counter().count();
  }

  private Fixture newFixture() {
    var factory = mock(SchemaObjectCache.SchemaObjectFactory.class);
    var meterRegistry = new SimpleMeterRegistry();
    var ticker = new FakeTicker();
    var cache =
        new SchemaObjectCache(
            CACHE_MAX_SIZE,
            LONG_TTL,
            TEST_CONSTANTS.SLA_USER_AGENT,
            SHORT_TTL,
            factory,
            meterRegistry,
            true,
            ticker);
    var requestContext1 =
        new RequestContext(
            TEST_CONSTANTS.TENANT, TEST_CONSTANTS.AUTH_TOKEN, TEST_CONSTANTS.USER_AGENT);
    var otherAuthToken = TEST_CONSTANTS.AUTH_TOKEN + "-other";
    var requestContext2 =
        new RequestContext(TEST_CONSTANTS.TENANT, otherAuthToken, TEST_CONSTANTS.USER_AGENT);
    return new Fixture(factory, cache, meterRegistry, requestContext1, requestContext2);
  }

  private record Fixture(
      SchemaObjectCache.SchemaObjectFactory factory,
      SchemaObjectCache cache,
      SimpleMeterRegistry meterRegistry,
      RequestContext requestContext1,
      RequestContext requestContext2) {}

  private static final class TestTableBasedSchemaObject extends TableBasedSchemaObject {

    private TestTableBasedSchemaObject(SchemaObjectIdentifier identifier) {
      super(identifier.type(), identifier);
    }

    @Override
    public VectorConfig vectorConfig() {
      return VectorConfig.NOT_ENABLED_CONFIG;
    }

    @Override
    public IndexUsage newIndexUsage() {
      return IndexUsage.NO_OP;
    }
  }
}
