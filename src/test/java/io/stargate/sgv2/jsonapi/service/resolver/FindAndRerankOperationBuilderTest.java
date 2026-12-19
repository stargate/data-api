package io.stargate.sgv2.jsonapi.service.resolver;

import static io.stargate.sgv2.jsonapi.TestConstants.rerankingModelConfig;
import static io.stargate.sgv2.jsonapi.TestConstants.rerankingProvidersConfig;
import static io.stargate.sgv2.jsonapi.config.constants.DocumentConstants.Fields.DOC_ID;
import static io.stargate.sgv2.jsonapi.config.constants.DocumentConstants.Fields.LEXICAL_CONTENT_FIELD;
import static io.stargate.sgv2.jsonapi.config.constants.DocumentConstants.Fields.VECTOR_EMBEDDING_FIELD;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.smallrye.mutiny.Uni;
import io.stargate.sgv2.jsonapi.TestConstants;
import io.stargate.sgv2.jsonapi.api.model.command.CommandContext;
import io.stargate.sgv2.jsonapi.api.model.command.CommandError;
import io.stargate.sgv2.jsonapi.api.model.command.CommandName;
import io.stargate.sgv2.jsonapi.api.model.command.CommandResult;
import io.stargate.sgv2.jsonapi.api.model.command.CommandStatus;
import io.stargate.sgv2.jsonapi.api.model.command.ResponseData;
import io.stargate.sgv2.jsonapi.api.model.command.clause.sort.SortExpression;
import io.stargate.sgv2.jsonapi.api.model.command.clause.sort.SortExpression2.FieldSortExpression;
import io.stargate.sgv2.jsonapi.api.model.command.clause.sort.SortExpression2.LexicalSortExpression;
import io.stargate.sgv2.jsonapi.api.model.command.clause.sort.SortExpression2.VectorSortExpression;
import io.stargate.sgv2.jsonapi.api.model.command.impl.FindAndRerankCommand;
import io.stargate.sgv2.jsonapi.api.model.command.impl.FindCommand;
import io.stargate.sgv2.jsonapi.api.model.command.tracing.RequestTracing;
import io.stargate.sgv2.jsonapi.api.request.RerankingCredentials;
import io.stargate.sgv2.jsonapi.config.constants.RerankingConstants;
import io.stargate.sgv2.jsonapi.exception.RequestException;
import io.stargate.sgv2.jsonapi.exception.SchemaException;
import io.stargate.sgv2.jsonapi.exception.SortException;
import io.stargate.sgv2.jsonapi.service.cqldriver.executor.VectorizeDefinition;
import io.stargate.sgv2.jsonapi.service.embedding.operation.EmbeddingProvider;
import io.stargate.sgv2.jsonapi.service.embedding.operation.TestEmbeddingProvider;
import io.stargate.sgv2.jsonapi.service.operation.Operation;
import io.stargate.sgv2.jsonapi.service.operation.reranking.DocumentScoresDesc;
import io.stargate.sgv2.jsonapi.service.operation.reranking.RerankingQuery;
import io.stargate.sgv2.jsonapi.service.projection.DocumentProjector;
import io.stargate.sgv2.jsonapi.service.provider.ApiModelSupport;
import io.stargate.sgv2.jsonapi.service.reranking.configuration.RerankingProvidersConfig;
import io.stargate.sgv2.jsonapi.service.reranking.operation.RerankingProvider;
import io.stargate.sgv2.jsonapi.service.schema.collections.CollectionRerankDef;
import io.stargate.sgv2.jsonapi.service.schema.collections.CollectionSchemaObject;
import io.stargate.sgv2.jsonapi.util.PathMatchLocator;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentCaptor;

/**
 * Tests for {@link FindAndRerankOperationBuilder}: the operation it builds from a {@link
 * FindAndRerankPlan} the test makes. The checks that make the plan are tested in {@link
 * FindAndRerankPlannerTest}.
 *
 * <p>The operation does not expose its tasks, so the tests check the providers the builder creates,
 * the hybridLimits it sets on the command context, and what happens when the test runs the
 * operation with mock reads: the inner finds it runs, and the ranks the reranking task gives the
 * documents each read finds.
 */
class FindAndRerankOperationBuilderTest {

  /** The vector of the plans that read with the vector from the command. */
  private static final float[] VECTOR = {0.1f, 0.2f, 0.3f};

  /** The vector {@link TestEmbeddingProvider} returns for the text of {@link #VECTORIZE_STEP}. */
  private static final float[] VECTORIZED = {0.25f, 0.25f, 0.25f};

  /** The text the lexical reads sort with. */
  private static final String LEXICAL_TEXT = "cows";

  /** The field sorts of the filter reads that sort. */
  private static final List<FieldSortExpression> FIELD_SORTS =
      List.of(new FieldSortExpression("age", false), new FieldSortExpression("name", true));

  /** The vectorize step of the plans that vectorize. */
  private static final FindAndRerankPlan.VectorizeStep VECTORIZE_STEP =
      new FindAndRerankPlan.VectorizeStep(
          "cheese", VECTOR.length, new VectorizeDefinition("custom", "custom", null, null));

  private static final CollectionRerankDef.RerankServiceDef RERANK_SERVICE =
      new CollectionRerankDef.RerankServiceDef("nvidia", TestConstants.RERANK_MODEL, null, null);

  private static final RerankingCredentials RERANKING_CREDENTIALS =
      new RerankingCredentials(new TestConstants().TENANT, "rerank-token");

  private static final FindAndRerankPlan.RerankStep RERANK_STEP =
      new FindAndRerankPlan.RerankStep(
          RERANK_SERVICE,
          mock(RerankingQuery.class),
          PathMatchLocator.forPath("body"),
          DocumentProjector.defaultProjector(),
          10,
          RERANKING_CREDENTIALS);

  /** The builder only reads the filter, the sort and the hybridLimits of the command. */
  private static final String EMPTY_COMMAND =
      """
      {"findAndRerank": {}}
      """;

  private final ObjectMapper objectMapper = new ObjectMapper();

  private final TestConstants TEST_CONSTANTS = new TestConstants();

  // the read tasks only keep the resolver, building the operation does not call it
  private final FindCommandResolver findCommandResolver = mock(FindCommandResolver.class);

  // ===========================================================================================
  // Providers
  // ===========================================================================================

  @Test
  void createsRerankingProviderFromRerankStep() throws Exception {
    var commandContext = commandContext();

    build(commandContext, plan(null, vectorReadPlan(50)));

    verify(commandContext.rerankingProviderFactory())
        .create(
            any(),
            any(),
            eq(RERANK_SERVICE.provider()),
            eq(RERANK_SERVICE.modelName()),
            any(),
            any());
  }

  @Test
  void callsRerankingProviderWithCredentialsOfRerankStep() throws Exception {
    var commandContext =
        TEST_CONSTANTS.collectionContext(
            CommandName.FIND_AND_RERANK,
            TEST_CONSTANTS.COLLECTION_SCHEMA_OBJECT,
            new SimpleMeterRegistry());
    var rerankingProvider = sameScoreRerankingProvider();
    when(commandContext.rerankingProviderFactory().create(any(), any(), any(), any(), any(), any()))
        .thenReturn(rerankingProvider);
    var read =
        readFinding(
            commandContext,
            """
            {"_id": "1", "body": "passage"}
            """);
    when(findCommandResolver.resolveCommand(eq(commandContext), any())).thenReturn(read);

    var result =
        build(commandContext, plan(null, vectorReadPlan(50)))
            .execute(commandContext)
            .await()
            .indefinitely()
            .get();

    assertThat(result.errors()).isEmpty();
    verify(rerankingProvider).rerank(any(), anyList(), eq(RERANKING_CREDENTIALS));
  }

  /** A plan that reads with the vector from the command has nothing to vectorize. */
  @ParameterizedTest(name = "{0}")
  @MethodSource("plansWithoutVectorize")
  void createsNoEmbeddingProviderWithoutVectorizeStep(String description, FindAndRerankPlan plan)
      throws Exception {
    var commandContext = commandContext();

    build(commandContext, plan);

    verifyNoInteractions(commandContext.embeddingProviderFactory());
  }

  static Stream<Arguments> plansWithoutVectorize() {
    return Stream.of(
        Arguments.of("vector read", plan(null, vectorReadPlan(50))),
        Arguments.of(
            "vector and lexical reads", plan(null, vectorReadPlan(50), lexicalReadPlan(25))),
        Arguments.of("filter read", plan(null, filterReadPlan(FIELD_SORTS, 50))));
  }

  /** The embedding provider for the vectorize step uses the service and dimension of the step. */
  @ParameterizedTest(name = "{0}")
  @MethodSource("plansWithVectorize")
  void createsEmbeddingProviderForVectorizeStep(String description, FindAndRerankPlan plan)
      throws Exception {
    var commandContext = commandContext();
    when(commandContext
            .embeddingProviderFactory()
            .create(any(), any(), any(), any(), anyInt(), any(), any(), any()))
        .thenReturn(mock(EmbeddingProvider.class));

    build(commandContext, plan);

    verify(commandContext.embeddingProviderFactory(), times(1).description(description))
        .create(
            any(),
            any(),
            eq(VECTORIZE_STEP.vectorizeDefinition().provider()),
            eq(VECTORIZE_STEP.vectorizeDefinition().modelName()),
            eq(VECTORIZE_STEP.dimension()),
            any(),
            any(),
            any());
  }

  static Stream<Arguments> plansWithVectorize() {
    return Stream.of(
        Arguments.of(
            "vectorize, then the vector read", plan(VECTORIZE_STEP, vectorizeReadPlan(50))),
        Arguments.of(
            "vectorize, then the vector and lexical reads",
            plan(VECTORIZE_STEP, vectorizeReadPlan(50), lexicalReadPlan(25))));
  }

  // ===========================================================================================
  // Reads
  // ===========================================================================================

  /**
   * The operation runs one inner find for each read of the plan, with the sort and the read limit
   * of the read. The reads run in parallel, so the test does not check their order.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("plansAndReads")
  void runsOneReadPerLeg(String description, FindAndRerankPlan plan, List<InnerRead> expectedReads)
      throws Exception {
    var reads = runAndCaptureReads(commandContext(), plan);

    assertThat(reads).as(description).containsExactlyInAnyOrderElementsOf(expectedReads);
  }

  static Stream<Arguments> plansAndReads() {
    return Stream.of(
        Arguments.of(
            "vector read", plan(null, vectorReadPlan(50)), List.of(vectorRead(VECTOR, 50))),
        Arguments.of(
            "vector and lexical reads",
            plan(null, vectorReadPlan(100), lexicalReadPlan(25)),
            List.of(vectorRead(VECTOR, 100), lexicalRead(25))),
        Arguments.of(
            "vectorize, then the vector read",
            plan(VECTORIZE_STEP, vectorizeReadPlan(50)),
            List.of(vectorRead(VECTORIZED, 50))),
        Arguments.of(
            "vectorize, then the vector and lexical reads",
            plan(VECTORIZE_STEP, vectorizeReadPlan(50), lexicalReadPlan(25)),
            List.of(vectorRead(VECTORIZED, 50), lexicalRead(25))),
        // the plan of a $lexical sort without $hybrid
        Arguments.of("lexical read", plan(null, lexicalReadPlan(25)), List.of(lexicalRead(25))),
        // the plans of a field sort and of no sort
        Arguments.of(
            "filter read with field sorts, in order",
            plan(null, filterReadPlan(FIELD_SORTS, 70)),
            List.of(new InnerRead("age=descending, name=ascending", 70, false, false))),
        Arguments.of(
            "filter read without field sorts",
            plan(null, filterReadPlan(List.of(), 50)),
            List.of(new InnerRead("", 50, false, false))));
  }

  /** The filter read uses the filter of the command, the same as the other reads. */
  @Test
  void filterReadUsesFilterOfCommand() throws Exception {
    var commandContext = commandContext();
    var command =
        command(
            """
            {"findAndRerank": {"filter": {"country": "nz"}, "sort": {"age": -1}}}
            """);
    var emptyRead = readFinding(commandContext);
    when(findCommandResolver.resolveCommand(eq(commandContext), any())).thenReturn(emptyRead);

    var result =
        build(commandContext, command, plan(null, filterReadPlan(FIELD_SORTS, 50)))
            .execute(commandContext)
            .await()
            .indefinitely()
            .get();

    assertThat(result.errors()).isEmpty();
    var findCommand = ArgumentCaptor.forClass(FindCommand.class);
    verify(findCommandResolver).resolveCommand(eq(commandContext), findCommand.capture());
    assertThat(findCommand.getValue().filterDefinition()).isSameAs(command.filterDefinition());
  }

  /**
   * A field sort is an in-memory sort, so the read fails when the filter matches too many
   * documents. The command returns the error of the read and does not rerank.
   */
  @Test
  void returnsErrorOfFailedFilterRead() throws Exception {
    var commandContext = commandContext();
    var rerankingProvider = mock(RerankingProvider.class);
    when(commandContext.rerankingProviderFactory().create(any(), any(), any(), any(), any(), any()))
        .thenReturn(rerankingProvider);
    var sortError =
        SortException.Code.OVERLOADED_SORT_ROW_LIMIT.get(
            Map.of("maxLimit", "100", "unit", "document"));
    Operation<CollectionSchemaObject> failedRead = mock();
    when(failedRead.execute(commandContext)).thenReturn(Uni.createFrom().failure(sortError));
    when(findCommandResolver.resolveCommand(eq(commandContext), any())).thenReturn(failedRead);

    var result =
        build(commandContext, plan(null, filterReadPlan(FIELD_SORTS, 50)))
            .execute(commandContext)
            .await()
            .indefinitely()
            .get();

    assertThat(result.errors())
        .singleElement()
        .extracting(CommandError::errorCode)
        .isEqualTo(SortException.Code.OVERLOADED_SORT_ROW_LIMIT.name());
    verify(rerankingProvider, never()).rerank(any(), anyList(), any());
  }

  /**
   * The inner finds get includeScores as includeSimilarity, and get includeSortVector. The two
   * options have different values, so the test fails if the builder swaps them.
   */
  @ParameterizedTest(name = "includeScores={0}, includeSortVector={1}")
  @CsvSource({"true, false", "false, true"})
  void readsUseIncludeScoresAndIncludeSortVectorOfPlan(
      boolean includeScores, boolean includeSortVector) throws Exception {
    var plan =
        new FindAndRerankPlan(
            null,
            List.of(vectorReadPlan(100), lexicalReadPlan(25)),
            RERANK_STEP,
            includeScores,
            includeSortVector);

    var reads = runAndCaptureReads(commandContext(), plan);

    assertThat(reads)
        .containsExactlyInAnyOrder(
            new InnerRead(vectorSort(VECTOR), 100, includeScores, includeSortVector),
            new InnerRead(lexicalSort(), 25, includeScores, includeSortVector));
  }

  /**
   * The reranking task ranks each document by the read that found it: the document from the vector
   * read gets a vector rank and no BM25 rank, and the document from the lexical read gets the
   * opposite.
   */
  @Test
  void ranksEachDocumentByTheLegThatReadIt() throws Exception {
    var commandContext =
        TEST_CONSTANTS.collectionContext(
            CommandName.FIND_AND_RERANK,
            TEST_CONSTANTS.VECTORIZE_LEXICAL_RERANK_COLLECTION_SCHEMA_OBJECT,
            new SimpleMeterRegistry());
    var rerankingProvider = sameScoreRerankingProvider();
    when(commandContext.rerankingProviderFactory().create(any(), any(), any(), any(), any(), any()))
        .thenReturn(rerankingProvider);

    // each read finds a different document, so the ranks of a document show which read found it
    var vectorRead =
        readFinding(
            commandContext,
            """
            {"_id": "from-vector", "body": "vector passage", "$similarity": 0.9}
            """);
    var lexicalRead =
        readFinding(
            commandContext,
            """
            {"_id": "from-lexical", "body": "lexical passage"}
            """);
    when(findCommandResolver.resolveCommand(eq(commandContext), any()))
        .thenAnswer(
            invocation -> {
              FindCommand findCommand = invocation.getArgument(1);
              var sortExpression =
                  findCommand.sortClause(commandContext).sortExpressions().getFirst();
              return sortExpression.hasVector() ? vectorRead : lexicalRead;
            });

    // includeScores, so the response has the ranks of each document
    var plan =
        new FindAndRerankPlan(
            null, List.of(vectorReadPlan(50), lexicalReadPlan(25)), RERANK_STEP, true, false);
    var result = build(commandContext, plan).execute(commandContext).await().indefinitely().get();

    assertThat(result.errors()).isEmpty();
    assertThat(ranksById(result))
        .isEqualTo(Map.of("from-vector", new Ranks(1, null), "from-lexical", new Ranks(null, 1)));
  }

  /**
   * The documents of a filter read get an RRF score from the order of the read, and no vector or
   * BM25 rank. The reranking scores are the same, so the RRF scores decide the order. The _ids sort
   * the other way, so the test fails if the order falls back to the _id.
   */
  @Test
  void ordersDocumentsOfFilterReadByReadOrderWhenRerankScoresAreEqual() throws Exception {
    var commandContext =
        TEST_CONSTANTS.collectionContext(
            CommandName.FIND_AND_RERANK,
            TEST_CONSTANTS.COLLECTION_SCHEMA_OBJECT,
            new SimpleMeterRegistry());
    var rerankingProvider = sameScoreRerankingProvider();
    when(commandContext.rerankingProviderFactory().create(any(), any(), any(), any(), any(), any()))
        .thenReturn(rerankingProvider);
    var filterRead =
        readFinding(
            commandContext,
            """
            {"_id": "b-first", "body": "first passage"}
            """,
            """
            {"_id": "a-second", "body": "second passage"}
            """);
    when(findCommandResolver.resolveCommand(eq(commandContext), any())).thenReturn(filterRead);

    // includeScores, so the response has the scores of each document
    var plan =
        new FindAndRerankPlan(
            null, List.of(filterReadPlan(FIELD_SORTS, 50)), RERANK_STEP, true, false);
    var result = build(commandContext, plan).execute(commandContext).await().indefinitely().get();

    assertThat(result.errors()).isEmpty();
    var documentIds =
        ((ResponseData.MultiResponseData) result.data())
            .documents().stream().map(document -> document.get(DOC_ID).asText()).toList();
    assertThat(documentIds).containsExactly("b-first", "a-second");
    assertThat(ranksById(result))
        .isEqualTo(Map.of("b-first", new Ranks(null, null), "a-second", new Ranks(null, null)));
    // RRF is 1 / (60 + rank)
    var rrfScores = scores(result).stream().map(scores -> scores.scores().rrf()).toList();
    assertThat(rrfScores).containsExactly((float) (1.0 / 61), (float) (1.0 / 62));
  }

  // ===========================================================================================
  // Command context
  // ===========================================================================================

  @Test
  void keepsExplicitHybridLimitsAtMaximumPageSizeOnCommandContext() throws Exception {
    var commandContext = commandContext();
    var command =
        command(
            """
            {"findAndRerank": {"sort": {"$hybrid": "cheese"},
             "options": {"hybridLimits": {"$vector": 100, "$lexical": 25}}}}
            """);

    build(commandContext, command, plan(null, vectorReadPlan(100), lexicalReadPlan(25)));

    assertThat(commandContext.getHybridLimits().vectorLimit())
        .isEqualTo(RerankingConstants.HybridSearchLimits.MAX);
    assertThat(commandContext.getHybridLimits().lexicalLimit()).isEqualTo(25);
  }

  /**
   * A sort without $hybrid has no hybridLimits, so both limits on the command context are the read
   * limit of its one read. The read limits are not the hybridLimits default, so the test fails if
   * the builder copies the default.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("plansOfSortsWithoutHybrid")
  void setsReadLimitOfOneLegAsHybridLimitsOnCommandContext(
      String description, String sort, FindAndRerankPlan plan, int readLimit) throws Exception {
    var commandContext = commandContext();
    var commandJson =
            """
        {"findAndRerank": {"sort": %s}}
        """
            .formatted(sort);

    build(commandContext, command(commandJson), plan);

    assertThat(commandContext.getHybridLimits().vectorLimit())
        .as("%s: vector limit", description)
        .isEqualTo(readLimit);
    assertThat(commandContext.getHybridLimits().lexicalLimit())
        .as("%s: lexical limit", description)
        .isEqualTo(readLimit);
  }

  static Stream<Arguments> plansOfSortsWithoutHybrid() {
    return Stream.of(
        Arguments.of(
            "$vector sort",
            """
            {"$vector": [0.1, 0.2, 0.3]}
            """,
            plan(null, vectorReadPlan(80)),
            80),
        Arguments.of(
            "$lexical sort",
            """
            {"$lexical": "cows"}
            """,
            plan(null, lexicalReadPlan(30)),
            30),
        Arguments.of(
            "field sort",
            """
            {"age": -1, "name": 1}
            """,
            plan(null, filterReadPlan(FIELD_SORTS, 70)),
            70),
        Arguments.of("no sort", "null", plan(null, filterReadPlan(List.of(), 60)), 60));
  }

  // ===========================================================================================
  // Helpers / no more tests below
  // ===========================================================================================

  private Operation<CollectionSchemaObject> build(
      CommandContext<CollectionSchemaObject> commandContext, FindAndRerankPlan plan)
      throws Exception {
    return build(commandContext, command(EMPTY_COMMAND), plan);
  }

  /** Builds the operation the way {@link FindAndRerankCommandResolver} does, from the plan. */
  private Operation<CollectionSchemaObject> build(
      CommandContext<CollectionSchemaObject> commandContext,
      FindAndRerankCommand command,
      FindAndRerankPlan plan) {
    return new FindAndRerankOperationBuilder(commandContext)
        .withCommand(command)
        .withPlan(plan)
        .withFindCommandResolver(findCommandResolver)
        .build();
  }

  /**
   * Builds the operation and runs it. Every inner find returns no documents, so the reranking task
   * does not call the reranking provider.
   *
   * @return The inner finds the operation ran, one for each read.
   */
  private List<InnerRead> runAndCaptureReads(
      CommandContext<CollectionSchemaObject> commandContext, FindAndRerankPlan plan)
      throws Exception {

    when(commandContext
            .embeddingProviderFactory()
            .create(any(), any(), any(), any(), anyInt(), any(), any(), any()))
        .thenReturn(TestEmbeddingProvider.TEST_EMBEDDING_PROVIDER);

    var emptyRead = readFinding(commandContext);
    when(findCommandResolver.resolveCommand(eq(commandContext), any())).thenReturn(emptyRead);

    var result = build(commandContext, plan).execute(commandContext).await().indefinitely().get();
    // the reranking task fails if a read did not fill the deferred result the task waits for
    assertThat(result.errors()).isEmpty();

    var findCommands = ArgumentCaptor.forClass(FindCommand.class);
    verify(findCommandResolver, times(plan.reads().size()))
        .resolveCommand(eq(commandContext), findCommands.capture());
    return findCommands.getAllValues().stream()
        .map(findCommand -> InnerRead.from(commandContext, findCommand))
        .toList();
  }

  /** An inner find that finds only these documents, no documents when there are none. */
  private Operation<CollectionSchemaObject> readFinding(
      CommandContext<CollectionSchemaObject> commandContext, String... documentsJson)
      throws Exception {
    var resultBuilder = CommandResult.multiDocumentBuilder(RequestTracing.NO_OP);
    for (var documentJson : documentsJson) {
      resultBuilder.addDocument(objectMapper.readTree(documentJson));
    }
    var found = resultBuilder.build();
    Operation<CollectionSchemaObject> read = mock();
    when(read.execute(commandContext)).thenReturn(Uni.createFrom().item(() -> () -> found));
    return read;
  }

  /**
   * A reranking provider that gives every passage the same score, so the ranks from the reads are
   * the only scores that differ between documents.
   */
  private static RerankingProvider sameScoreRerankingProvider() {
    var rerankingProvider = mock(RerankingProvider.class);
    // the reranking metrics are tagged with the model name
    when(rerankingProvider.modelName()).thenReturn("test-model");
    when(rerankingProvider.rerank(any(), anyList(), any()))
        .thenAnswer(
            invocation -> {
              List<String> passages = invocation.getArgument(1);
              var ranks =
                  IntStream.range(0, passages.size())
                      .mapToObj(index -> new RerankingProvider.Rank(index, 0.5f))
                      .toList();
              // no model usage, so there is no billing event
              return Uni.createFrom().item(new RerankingProvider.RerankingResponse(ranks, null));
            });
    return rerankingProvider;
  }

  /**
   * The ranks of a document in the response.
   *
   * @param vectorRank The rank from the vector read, <code>null</code> when it did not find the
   *     document.
   * @param bm25Rank The rank from the lexical read, <code>null</code> when it did not find the
   *     document.
   */
  private record Ranks(Integer vectorRank, Integer bm25Rank) {}

  /** The scores in the response, in the same order as the documents. */
  @SuppressWarnings("unchecked")
  private static List<DocumentScoresDesc> scores(CommandResult result) {
    return (List<DocumentScoresDesc>) result.status().get(CommandStatus.DOCUMENT_RESPONSES);
  }

  /** The ranks in the response, by the _id of their document. */
  private static Map<String, Ranks> ranksById(CommandResult result) {
    var documents = ((ResponseData.MultiResponseData) result.data()).documents();
    var scores = scores(result);
    // the response lists the scores in the same order as the documents
    assertThat(scores).hasSameSizeAs(documents);
    return IntStream.range(0, documents.size())
        .boxed()
        .collect(
            Collectors.toMap(
                index -> documents.get(index).get(DOC_ID).asText(),
                index ->
                    new Ranks(
                        scores.get(index).scores().vectorRank(),
                        scores.get(index).scores().bm25Rank())));
  }

  private FindAndRerankCommand command(String json) throws Exception {
    return objectMapper.readValue(json, FindAndRerankCommand.class);
  }

  /** A context for a collection that can run every kind of sort, with a mock reranking provider. */
  private CommandContext<CollectionSchemaObject> commandContext() {
    var commandContext =
        TEST_CONSTANTS.collectionContext(
            CommandName.FIND_AND_RERANK,
            TEST_CONSTANTS.VECTORIZE_LEXICAL_RERANK_COLLECTION_SCHEMA_OBJECT);
    when(commandContext.rerankingProviderFactory().create(any(), any(), any(), any(), any(), any()))
        .thenReturn(mock(RerankingProvider.class));
    return commandContext;
  }

  private static FindAndRerankPlan plan(
      FindAndRerankPlan.VectorizeStep vectorizeStep, FindAndRerankPlan.ReadPlan... reads) {
    return new FindAndRerankPlan(vectorizeStep, List.of(reads), RERANK_STEP, false, false);
  }

  /** A read with {@link #VECTOR}. */
  private static FindAndRerankPlan.ReadPlan vectorReadPlan(int readLimit) {
    return new FindAndRerankPlan.VectorReadPlan(new VectorSortExpression(VECTOR), readLimit);
  }

  /** A read with the vector from the vectorize step. */
  private static FindAndRerankPlan.ReadPlan vectorizeReadPlan(int readLimit) {
    return new FindAndRerankPlan.VectorizeReadPlan(readLimit);
  }

  /** A read with {@link #LEXICAL_TEXT}. */
  private static FindAndRerankPlan.ReadPlan lexicalReadPlan(int readLimit) {
    return new FindAndRerankPlan.LexicalReadPlan(
        new LexicalSortExpression(LEXICAL_TEXT), readLimit);
  }

  /** A read with the field sorts. It does not sort when the list is empty. */
  private static FindAndRerankPlan.ReadPlan filterReadPlan(
      List<FieldSortExpression> sorts, int readLimit) {
    return new FindAndRerankPlan.FilterReadPlan(sorts, readLimit);
  }

  /**
   * An inner find the operation ran.
   *
   * @param sort The sort expressions of the find as <code>path=value</code> text, so that a vector
   *     compares by value. The value of a field sort is <code>ascending</code> or <code>descending
   *     </code>.
   * @param limit The limit of the find.
   * @param includeSimilarity The <code>includeSimilarity</code> option of the find.
   * @param includeSortVector The <code>includeSortVector</code> option of the find.
   */
  private record InnerRead(
      String sort, int limit, boolean includeSimilarity, boolean includeSortVector) {

    static InnerRead from(
        CommandContext<CollectionSchemaObject> commandContext, FindCommand findCommand) {
      var sort =
          findCommand.sortClause(commandContext).sortExpressions().stream()
              .map(expression -> expression.getPath() + "=" + sortValue(expression))
              .collect(Collectors.joining(", "));
      var options = findCommand.options();
      return new InnerRead(
          sort, options.limit(), options.includeSimilarity(), options.includeSortVector());
    }

    private static String sortValue(SortExpression expression) {
      if (expression.hasVector()) {
        return Arrays.toString(expression.getVector());
      }
      if (expression.isLexicalSort()) {
        return expression.getLexicalQuery();
      }
      return expression.isAscending() ? "ascending" : "descending";
    }
  }

  /** The inner find for a vector read, without includeSimilarity and includeSortVector. */
  private static InnerRead vectorRead(float[] vector, int limit) {
    return new InnerRead(vectorSort(vector), limit, false, false);
  }

  /**
   * The inner find for {@link #lexicalReadPlan(int)}, without includeSimilarity and
   * includeSortVector.
   */
  private static InnerRead lexicalRead(int limit) {
    return new InnerRead(lexicalSort(), limit, false, false);
  }

  private static String vectorSort(float[] vector) {
    return VECTOR_EMBEDDING_FIELD + "=" + Arrays.toString(vector);
  }

  private static String lexicalSort() {
    return LEXICAL_CONTENT_FIELD + "=" + LEXICAL_TEXT;
  }

  /** Helper that calls the centralized validation with the override error code. */
  private static void validateOverride(
      RerankingProvidersConfig config, String provider, String modelName) {
    CollectionRerankDef.validateServiceDesc(
        config, provider, modelName, null, null, RequestException.Code.INVALID_RERANK_OVERRIDE);
  }

  @Nested
  class ValidateRerankOverride {

    // Shared config: nvidia provider enabled with a single supported model
    private final RerankingProvidersConfig NVIDIA_SUPPORTED =
        rerankingProvidersConfig(
            "nvidia",
            true,
            rerankingModelConfig("nvidia/rerank-v1", ApiModelSupport.SupportStatus.SUPPORTED));

    @Test
    void shouldAcceptSupportedProviderAndModel() {
      assertThatCode(() -> validateOverride(NVIDIA_SUPPORTED, "nvidia", "nvidia/rerank-v1"))
          .doesNotThrowAnyException();
    }

    @Test
    void shouldRejectUnknownProvider() {
      assertThatThrownBy(() -> validateOverride(NVIDIA_SUPPORTED, "unknown-provider", "some-model"))
          .isInstanceOf(RequestException.class)
          .hasFieldOrPropertyWithValue("code", RequestException.Code.INVALID_RERANK_OVERRIDE.name())
          .hasMessageContaining("unknown-provider");
    }

    @Test
    void shouldRejectDisabledProvider() {
      var disabledConfig =
          rerankingProvidersConfig(
              "nvidia",
              false,
              rerankingModelConfig("nvidia/rerank-v1", ApiModelSupport.SupportStatus.SUPPORTED));

      assertThatThrownBy(() -> validateOverride(disabledConfig, "nvidia", "nvidia/rerank-v1"))
          .isInstanceOf(RequestException.class)
          .hasFieldOrPropertyWithValue("code", RequestException.Code.INVALID_RERANK_OVERRIDE.name())
          .hasMessageContaining("disabled");
    }

    @Test
    void shouldRejectNullModelName() {
      assertThatThrownBy(() -> validateOverride(NVIDIA_SUPPORTED, "nvidia", null))
          .isInstanceOf(RequestException.class)
          .hasFieldOrPropertyWithValue("code", RequestException.Code.INVALID_RERANK_OVERRIDE.name())
          .hasMessageContaining("Model name is required");
    }

    @Test
    void shouldRejectUnknownModel() {
      assertThatThrownBy(
              () -> validateOverride(NVIDIA_SUPPORTED, "nvidia", "nvidia/nonexistent-model"))
          .isInstanceOf(RequestException.class)
          .hasFieldOrPropertyWithValue("code", RequestException.Code.INVALID_RERANK_OVERRIDE.name())
          .hasMessageContaining("nonexistent-model");
    }

    @Test
    void shouldRejectDeprecatedModel() {
      var config =
          rerankingProvidersConfig(
              "nvidia",
              true,
              rerankingModelConfig("nvidia/old-model", ApiModelSupport.SupportStatus.DEPRECATED));

      assertThatThrownBy(() -> validateOverride(config, "nvidia", "nvidia/old-model"))
          .isInstanceOf(SchemaException.class)
          .hasFieldOrPropertyWithValue("code", SchemaException.Code.DEPRECATED_AI_MODEL.name());
    }

    @Test
    void shouldRejectEndOfLifeModel() {
      var config =
          rerankingProvidersConfig(
              "nvidia",
              true,
              rerankingModelConfig("nvidia/eol-model", ApiModelSupport.SupportStatus.END_OF_LIFE));

      assertThatThrownBy(() -> validateOverride(config, "nvidia", "nvidia/eol-model"))
          .isInstanceOf(SchemaException.class)
          .hasFieldOrPropertyWithValue("code", SchemaException.Code.END_OF_LIFE_AI_MODEL.name());
    }

    @Test
    void shouldRejectUnknownProviderBeforeCheckingModelName() {
      // When both provider is unknown AND modelName is null, the provider check should
      // come first — user gets the more actionable "provider not supported" error
      assertThatThrownBy(() -> validateOverride(NVIDIA_SUPPORTED, "unknown-provider", null))
          .isInstanceOf(RequestException.class)
          .hasFieldOrPropertyWithValue("code", RequestException.Code.INVALID_RERANK_OVERRIDE.name())
          .hasMessageContaining("unknown-provider")
          .hasMessageContaining("not supported");
    }

    @Test
    void shouldRejectDisabledProviderBeforeCheckingModelName() {
      // When provider is disabled AND modelName is null, the disabled check should
      // come first — user gets "provider disabled" instead of "modelName required"
      var disabledConfig =
          rerankingProvidersConfig(
              "nvidia",
              false,
              rerankingModelConfig("nvidia/rerank-v1", ApiModelSupport.SupportStatus.SUPPORTED));

      assertThatThrownBy(() -> validateOverride(disabledConfig, "nvidia", null))
          .isInstanceOf(RequestException.class)
          .hasFieldOrPropertyWithValue("code", RequestException.Code.INVALID_RERANK_OVERRIDE.name())
          .hasMessageContaining("disabled");
    }
  }
}
