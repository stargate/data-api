package io.stargate.sgv2.jsonapi.service.resolver;

import static io.stargate.sgv2.jsonapi.TestConstants.rerankingModelConfig;
import static io.stargate.sgv2.jsonapi.TestConstants.rerankingProvidersConfig;
import static io.stargate.sgv2.jsonapi.config.constants.DocumentConstants.Fields.LEXICAL_CONTENT_FIELD;
import static io.stargate.sgv2.jsonapi.config.constants.DocumentConstants.Fields.VECTOR_EMBEDDING_TEXT_FIELD;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrowsExactly;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.stargate.sgv2.jsonapi.TestConstants;
import io.stargate.sgv2.jsonapi.api.model.command.CommandConfig;
import io.stargate.sgv2.jsonapi.api.model.command.CommandContext;
import io.stargate.sgv2.jsonapi.api.model.command.CommandName;
import io.stargate.sgv2.jsonapi.api.model.command.clause.sort.SortExpression2.FieldSortExpression;
import io.stargate.sgv2.jsonapi.api.model.command.clause.sort.SortExpression2.LexicalSortExpression;
import io.stargate.sgv2.jsonapi.api.model.command.clause.sort.SortExpression2.VectorSortExpression;
import io.stargate.sgv2.jsonapi.api.model.command.impl.FindAndRerankCommand;
import io.stargate.sgv2.jsonapi.api.request.RerankingCredentials;
import io.stargate.sgv2.jsonapi.config.IntConfigWithBounds;
import io.stargate.sgv2.jsonapi.config.OperationsConfig;
import io.stargate.sgv2.jsonapi.config.constants.RerankingConstants;
import io.stargate.sgv2.jsonapi.exception.APIException;
import io.stargate.sgv2.jsonapi.exception.ErrorCode;
import io.stargate.sgv2.jsonapi.exception.ProjectionException;
import io.stargate.sgv2.jsonapi.exception.RequestException;
import io.stargate.sgv2.jsonapi.exception.SchemaException;
import io.stargate.sgv2.jsonapi.exception.SortException;
import io.stargate.sgv2.jsonapi.exception.UpdateException;
import io.stargate.sgv2.jsonapi.service.operation.reranking.RerankingQuery;
import io.stargate.sgv2.jsonapi.service.provider.ApiModelSupport;
import io.stargate.sgv2.jsonapi.service.reranking.configuration.RerankingProvidersConfig.RerankingProviderConfig.AuthenticationConfig;
import io.stargate.sgv2.jsonapi.service.reranking.configuration.RerankingProvidersConfig.RerankingProviderConfig.AuthenticationType;
import io.stargate.sgv2.jsonapi.service.reranking.configuration.RerankingProvidersConfigImpl;
import io.stargate.sgv2.jsonapi.service.reranking.configuration.RerankingProvidersConfigImpl.RerankingProviderConfigImpl.AuthenticationConfigImpl;
import io.stargate.sgv2.jsonapi.service.schema.collections.CollectionRerankDef;
import io.stargate.sgv2.jsonapi.service.schema.collections.CollectionSchemaObject;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Tests for {@link FindAndRerankPlanner}: the reads it plans for each kind of sort, and the error
 * for each check.
 */
class FindAndRerankPlannerTest {

  private static final String RERANK_OPTIONS =
      """
      {"rerankQuery": "q", "rerankOn": "body"}
      """;

  /** The sort of the rerank service and options cases, it can run on VECTOR_LEXICAL. */
  private static final String VECTOR_SORT =
      """
      {"$hybrid": {"$vector": [0.1, 0.2, 0.3]}}
      """;

  /** A sort without $hybrid, for the cases of the limit options. */
  private static final String SINGLE_LEG_SORT =
      """
      {"$vectorize": "cheese"}
      """;

  /** The vector in the sorts of the cases. */
  private static final float[] VECTOR = {0.1f, 0.2f, 0.3f};

  private static final int DEFAULT_READ_LIMIT = RerankingConstants.HybridSearchLimits.DEFAULT;

  /**
   * The default rerankCandidateLimit in the config of the cases. It is not the hybridLimits
   * default, so a case fails if a sort without $hybrid reads with the hybridLimits default.
   */
  private static final int DEFAULT_CANDIDATE_LIMIT = 40;

  private static final AuthenticationConfig ENABLED = new AuthenticationConfigImpl(true, List.of());
  private static final AuthenticationConfig DISABLED =
      new AuthenticationConfigImpl(false, List.of());

  /** The authentication types of a provider that needs a key from the user. */
  private static final Map<AuthenticationType, AuthenticationConfig> HEADER_ONLY =
      Map.of(AuthenticationType.NONE, DISABLED, AuthenticationType.HEADER, ENABLED);

  // The lines of the errors that name the collection, formatted with the keyspace and collection
  private static final String NO_VECTOR_LINE =
      "The collection %s.%s does not have vectors enabled.";
  private static final String NO_VECTORIZE_LINE =
      "The collection %s.%s does not have vectorize enabled.";
  private static final String NO_LEXICAL_INDEX_LINE =
      "The collection without a lexical index: %s.%s.";

  private final ObjectMapper objectMapper = new ObjectMapper();

  private final TestConstants TEST_CONSTANTS = new TestConstants();

  // ===========================================================================================
  // Reads
  // ===========================================================================================

  @ParameterizedTest(name = "{0}")
  @MethodSource("readCases")
  void plansReads(ReadCase readCase) throws Exception {
    var plan =
        FindAndRerankPlanner.plan(
            command(readCase.sort(), readCase.options()), commandContext(readCase.collection()));

    assertThat(plan.vectorizeStep() == null ? null : plan.vectorizeStep().text())
        .as("%s: text to vectorize", readCase.description())
        .isEqualTo(readCase.vectorizeText());
    assertThat(plan.reads())
        .as("%s: reads", readCase.description())
        .containsExactlyInAnyOrderElementsOf(readCase.reads());
  }

  /**
   * A case for {@link #plansReads}. The name of the test is the description.
   *
   * @param description What the case is about.
   * @param sort The JSON for the sort.
   * @param options The JSON for the options.
   * @param collection The collection the command runs on.
   * @param vectorizeText The text the plan vectorizes, or <code>null</code> when the plan has no
   *     vectorize step.
   * @param reads The reads the plan has, in any order.
   */
  private record ReadCase(
      String description,
      String sort,
      String options,
      Collection collection,
      String vectorizeText,
      List<FindAndRerankPlan.ReadPlan> reads) {

    @Override
    public String toString() {
      return description;
    }
  }

  static Stream<ReadCase> readCases() {
    return Stream.of(
        new ReadCase(
            "$hybrid text, collection with a lexical index",
            """
            {"$hybrid": "cheese"}
            """,
            RERANK_OPTIONS,
            Collection.VECTORIZE_LEXICAL,
            "cheese",
            List.of(vectorizeRead(DEFAULT_READ_LIMIT), lexicalRead("cheese", DEFAULT_READ_LIMIT))),
        new ReadCase(
            "$hybrid text, collection without a lexical index",
            """
            {"$hybrid": "cheese"}
            """,
            RERANK_OPTIONS,
            Collection.VECTORIZE_NO_LEXICAL,
            "cheese",
            List.of(vectorizeRead(DEFAULT_READ_LIMIT))),
        new ReadCase(
            "$vectorize",
            """
            {"$hybrid": {"$vectorize": "cheese"}}
            """,
            RERANK_OPTIONS,
            Collection.VECTORIZE_NO_LEXICAL,
            "cheese",
            List.of(vectorizeRead(DEFAULT_READ_LIMIT))),
        new ReadCase(
            "$vector",
            VECTOR_SORT,
            RERANK_OPTIONS,
            Collection.VECTOR_LEXICAL,
            null,
            List.of(vectorRead(DEFAULT_READ_LIMIT))),
        new ReadCase(
            "$vectorize and $vector, $vectorize is used",
            """
            {"$hybrid": {"$vectorize": "cheese", "$vector": [0.1, 0.2, 0.3]}}
            """,
            RERANK_OPTIONS,
            Collection.VECTORIZE_NO_LEXICAL,
            "cheese",
            List.of(vectorizeRead(DEFAULT_READ_LIMIT))),
        new ReadCase(
            "$vectorize and $lexical",
            """
            {"$hybrid": {"$vectorize": "cheese", "$lexical": "cows"}}
            """,
            RERANK_OPTIONS,
            Collection.VECTORIZE_LEXICAL,
            "cheese",
            List.of(vectorizeRead(DEFAULT_READ_LIMIT), lexicalRead("cows", DEFAULT_READ_LIMIT))),
        new ReadCase(
            "$vector and $lexical",
            """
            {"$hybrid": {"$vector": [0.1, 0.2, 0.3], "$lexical": "cows"}}
            """,
            RERANK_OPTIONS,
            Collection.VECTOR_LEXICAL,
            null,
            List.of(vectorRead(DEFAULT_READ_LIMIT), lexicalRead("cows", DEFAULT_READ_LIMIT))),
        new ReadCase(
            "$lexical null, no lexical index needed",
            """
            {"$hybrid": {"$vectorize": "cheese", "$lexical": null}}
            """,
            RERANK_OPTIONS,
            Collection.VECTORIZE_NO_LEXICAL,
            "cheese",
            List.of(vectorizeRead(DEFAULT_READ_LIMIT))),
        new ReadCase(
            "$lexical empty, no lexical index needed",
            """
            {"$hybrid": {"$vectorize": "cheese", "$lexical": ""}}
            """,
            RERANK_OPTIONS,
            Collection.VECTORIZE_NO_LEXICAL,
            "cheese",
            List.of(vectorizeRead(DEFAULT_READ_LIMIT))),
        new ReadCase(
            "hybridLimits for each leg",
            """
            {"$hybrid": {"$vector": [0.1, 0.2, 0.3], "$lexical": "cows"}}
            """,
            """
            {"rerankQuery": "q", "rerankOn": "body",
             "hybridLimits": {"$vector": 100, "$lexical": 25}}
            """,
            Collection.VECTOR_LEXICAL,
            null,
            List.of(vectorRead(100), lexicalRead("cows", 25))),
        new ReadCase(
            "hybridLimits as one number for both legs",
            """
            {"$hybrid": {"$vector": [0.1, 0.2, 0.3], "$lexical": "cows"}}
            """,
            """
            {"rerankQuery": "q", "rerankOn": "body", "hybridLimits": 30}
            """,
            Collection.VECTOR_LEXICAL,
            null,
            List.of(vectorRead(30), lexicalRead("cows", 30))),
        new ReadCase(
            "hybridLimits at the min of the bounds",
            """
            {"$hybrid": {"$vector": [0.1, 0.2, 0.3], "$lexical": "cows"}}
            """,
            """
            {"rerankQuery": "q", "rerankOn": "body", "hybridLimits": 1}
            """,
            Collection.VECTOR_LEXICAL,
            null,
            List.of(vectorRead(1), lexicalRead("cows", 1))),
        new ReadCase(
            "hybridLimits at the max of the bounds",
            """
            {"$hybrid": {"$vector": [0.1, 0.2, 0.3], "$lexical": "cows"}}
            """,
            """
            {"rerankQuery": "q", "rerankOn": "body", "hybridLimits": 100}
            """,
            Collection.VECTOR_LEXICAL,
            null,
            List.of(vectorRead(100), lexicalRead("cows", 100))),
        new ReadCase(
            "rerankCandidateLimit null, the option is not set",
            """
            {"$hybrid": {"$vector": [0.1, 0.2, 0.3], "$lexical": "cows"}}
            """,
            """
            {"rerankQuery": "q", "rerankOn": "body", "rerankCandidateLimit": null}
            """,
            Collection.VECTOR_LEXICAL,
            null,
            List.of(vectorRead(DEFAULT_READ_LIMIT), lexicalRead("cows", DEFAULT_READ_LIMIT))),
        new ReadCase(
            "sort without $hybrid: $vectorize",
            """
            {"$vectorize": "cheese"}
            """,
            RERANK_OPTIONS,
            Collection.VECTORIZE_NO_LEXICAL,
            "cheese",
            List.of(vectorizeRead(DEFAULT_CANDIDATE_LIMIT))),
        new ReadCase(
            "sort without $hybrid: $vector",
            """
            {"$vector": [0.1, 0.2, 0.3]}
            """,
            RERANK_OPTIONS,
            Collection.VECTOR_LEXICAL,
            null,
            List.of(vectorRead(DEFAULT_CANDIDATE_LIMIT))),
        new ReadCase(
            "sort without $hybrid: $lexical",
            """
            {"$lexical": "cows"}
            """,
            RERANK_OPTIONS,
            Collection.VECTORIZE_LEXICAL,
            null,
            List.of(lexicalRead("cows", DEFAULT_CANDIDATE_LIMIT))),
        new ReadCase(
            "sort without $hybrid: $lexical, collection without vector",
            """
            {"$lexical": "cows"}
            """,
            RERANK_OPTIONS,
            Collection.LEXICAL_NO_VECTOR,
            null,
            List.of(lexicalRead("cows", DEFAULT_CANDIDATE_LIMIT))),
        new ReadCase(
            "sort without $hybrid: two field sorts, in order",
            """
            {"age": -1, "name": 1}
            """,
            RERANK_OPTIONS,
            Collection.VECTORIZE_LEXICAL,
            null,
            List.of(
                filterRead(
                    List.of(
                        new FieldSortExpression("age", false),
                        new FieldSortExpression("name", true)),
                    DEFAULT_CANDIDATE_LIMIT))),
        new ReadCase(
            "sort without $hybrid: field sort, collection without vector",
            """
            {"age": -1}
            """,
            RERANK_OPTIONS,
            Collection.LEXICAL_NO_VECTOR,
            null,
            List.of(
                filterRead(
                    List.of(new FieldSortExpression("age", false)), DEFAULT_CANDIDATE_LIMIT))),
        new ReadCase(
            "sort without $hybrid: field sort on the one indexed field",
            """
            {"age": 1}
            """,
            RERANK_OPTIONS,
            Collection.AGE_INDEXED,
            null,
            List.of(
                filterRead(
                    List.of(new FieldSortExpression("age", true)), DEFAULT_CANDIDATE_LIMIT))),
        new ReadCase(
            "no sort",
            null,
            RERANK_OPTIONS,
            Collection.VECTORIZE_LEXICAL,
            null,
            List.of(filterRead(List.of(), DEFAULT_CANDIDATE_LIMIT))),
        new ReadCase(
            "sort empty",
            """
            {}
            """,
            RERANK_OPTIONS,
            Collection.VECTORIZE_LEXICAL,
            null,
            List.of(filterRead(List.of(), DEFAULT_CANDIDATE_LIMIT))),
        new ReadCase(
            "sort null",
            """
            null
            """,
            RERANK_OPTIONS,
            Collection.VECTORIZE_LEXICAL,
            null,
            List.of(filterRead(List.of(), DEFAULT_CANDIDATE_LIMIT))),
        new ReadCase(
            "no sort, collection that indexes only one field",
            null,
            RERANK_OPTIONS,
            Collection.AGE_INDEXED,
            null,
            List.of(filterRead(List.of(), DEFAULT_CANDIDATE_LIMIT))));
  }

  // ===========================================================================================
  // Sort errors
  // ===========================================================================================

  /** The collection supports every kind of sort, so only the sort itself is wrong. */
  @ParameterizedTest(name = "{0}")
  @MethodSource("sortErrorCases")
  void rejectsSort(String description, String sort, SortException.Code code) throws Exception {
    assertPlanFails(
        description,
        command(sort, RERANK_OPTIONS),
        Collection.VECTORIZE_LEXICAL,
        SortException.class,
        code);
  }

  static Stream<Arguments> sortErrorCases() {
    return Stream.of(
        Arguments.of(
            "$hybrid text empty",
            """
            {"$hybrid": ""}
            """,
            SortException.Code.MISSING_HYBRID_SORT_VALUE),
        Arguments.of(
            "$hybrid text blank",
            """
            {"$hybrid": "   "}
            """,
            SortException.Code.MISSING_HYBRID_SORT_VALUE),
        Arguments.of(
            "$hybrid object empty",
            """
            {"$hybrid": {}}
            """,
            SortException.Code.MISSING_HYBRID_SORT_VALUE),
        Arguments.of(
            "$vectorize null",
            """
            {"$hybrid": {"$vectorize": null}}
            """,
            SortException.Code.MISSING_HYBRID_SORT_VALUE),
        Arguments.of(
            "$vector null",
            """
            {"$hybrid": {"$vector": null}}
            """,
            SortException.Code.MISSING_HYBRID_SORT_VALUE),
        Arguments.of(
            "$lexical null",
            """
            {"$hybrid": {"$lexical": null}}
            """,
            SortException.Code.MISSING_HYBRID_SORT_VALUE),
        Arguments.of(
            "$lexical empty",
            """
            {"$hybrid": {"$lexical": ""}}
            """,
            SortException.Code.MISSING_HYBRID_SORT_VALUE),
        Arguments.of(
            "$lexical only",
            """
            {"$hybrid": {"$lexical": "cows"}}
            """,
            SortException.Code.MISSING_VECTOR_OR_VECTORIZE_IN_HYBRID_SORT),
        Arguments.of(
            "$lexical with $vectorize null",
            """
            {"$hybrid": {"$lexical": "cows", "$vectorize": null}}
            """,
            SortException.Code.MISSING_VECTOR_OR_VECTORIZE_IN_HYBRID_SORT),
        Arguments.of(
            "$lexical with $vectorize blank",
            """
            {"$hybrid": {"$lexical": "cows", "$vectorize": "   "}}
            """,
            SortException.Code.MISSING_VECTOR_OR_VECTORIZE_IN_HYBRID_SORT),
        Arguments.of(
            "$lexical with $vector null",
            """
            {"$hybrid": {"$lexical": "cows", "$vector": null}}
            """,
            SortException.Code.MISSING_VECTOR_OR_VECTORIZE_IN_HYBRID_SORT));
  }

  /**
   * A field sort can only use the paths the collection indexes. The planner checks the paths, so
   * the command fails before the read runs. The error names the first path that is not indexed.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("unindexedFieldSortCases")
  void rejectsFieldSortOnPathNotIndexed(String description, String sort) throws Exception {
    var ex =
        assertPlanFails(
            description,
            command(sort, RERANK_OPTIONS),
            Collection.AGE_INDEXED,
            SortException.class,
            SortException.Code.SORT_CLAUSE_PATH_UNINDEXED);

    assertThat(ex).as(description).hasMessageContaining("Collection field 'name' is not indexed");
  }

  static Stream<Arguments> unindexedFieldSortCases() {
    return Stream.of(
        Arguments.of(
            "one field sort",
            """
            {"name": 1}
            """),
        Arguments.of(
            "the second field sort",
            """
            {"age": -1, "name": 1}
            """));
  }

  // ===========================================================================================
  // Sorts the collection cannot run
  // ===========================================================================================

  /** The error names the collection, the line is one of the *_LINE formats. */
  @ParameterizedTest(name = "{0}")
  @MethodSource("collectionSupportErrorCases")
  void rejectsSortTheCollectionCannotRun(
      String description,
      String sort,
      Collection collection,
      Class<? extends APIException> exceptionClass,
      ErrorCode<?> code,
      String collectionLine)
      throws Exception {
    var ex =
        assertPlanFails(
            description, command(sort, RERANK_OPTIONS), collection, exceptionClass, code);

    assertThat(ex)
        .as(description)
        .hasMessageContaining(
            collectionLine.formatted(TEST_CONSTANTS.KEYSPACE_NAME, TEST_CONSTANTS.COLLECTION_NAME));
  }

  static Stream<Arguments> collectionSupportErrorCases() {
    return Stream.of(
        Arguments.of(
            "$hybrid text, collection without vectorize",
            """
            {"$hybrid": "cheese"}
            """,
            Collection.VECTOR_LEXICAL,
            SortException.class,
            SortException.Code.UNSUPPORTED_VECTORIZE_SORT_FOR_COLLECTION,
            NO_VECTORIZE_LINE),
        Arguments.of(
            "$vectorize, collection without vectorize",
            """
            {"$hybrid": {"$vectorize": "cheese"}}
            """,
            Collection.VECTOR_LEXICAL,
            SortException.class,
            SortException.Code.UNSUPPORTED_VECTORIZE_SORT_FOR_COLLECTION,
            NO_VECTORIZE_LINE),
        Arguments.of(
            "$hybrid text, collection without vector",
            """
            {"$hybrid": "cheese"}
            """,
            Collection.LEXICAL_NO_VECTOR,
            SortException.class,
            SortException.Code.UNSUPPORTED_VECTOR_SORT_FOR_COLLECTION,
            NO_VECTOR_LINE),
        Arguments.of(
            "$vectorize, collection without vector",
            """
            {"$hybrid": {"$vectorize": "cheese"}}
            """,
            Collection.LEXICAL_NO_VECTOR,
            SortException.class,
            SortException.Code.UNSUPPORTED_VECTOR_SORT_FOR_COLLECTION,
            NO_VECTOR_LINE),
        Arguments.of(
            "$vector, collection without vector",
            VECTOR_SORT,
            Collection.LEXICAL_NO_VECTOR,
            SortException.class,
            SortException.Code.UNSUPPORTED_VECTOR_SORT_FOR_COLLECTION,
            NO_VECTOR_LINE),
        Arguments.of(
            "$lexical, collection without a lexical index",
            """
            {"$hybrid": {"$vectorize": "cheese", "$lexical": "cows"}}
            """,
            Collection.VECTORIZE_NO_LEXICAL,
            SchemaException.class,
            SchemaException.Code.LEXICAL_NOT_ENABLED_FOR_COLLECTION,
            NO_LEXICAL_INDEX_LINE),
        Arguments.of(
            "sort without $hybrid: $vectorize, collection without vectorize",
            """
            {"$vectorize": "cheese"}
            """,
            Collection.VECTOR_LEXICAL,
            SortException.class,
            SortException.Code.UNSUPPORTED_VECTORIZE_SORT_FOR_COLLECTION,
            NO_VECTORIZE_LINE),
        Arguments.of(
            "sort without $hybrid: $vectorize, collection without vector",
            """
            {"$vectorize": "cheese"}
            """,
            Collection.LEXICAL_NO_VECTOR,
            SortException.class,
            SortException.Code.UNSUPPORTED_VECTOR_SORT_FOR_COLLECTION,
            NO_VECTOR_LINE),
        Arguments.of(
            "sort without $hybrid: $vector, collection without vector",
            """
            {"$vector": [0.1, 0.2, 0.3]}
            """,
            Collection.LEXICAL_NO_VECTOR,
            SortException.class,
            SortException.Code.UNSUPPORTED_VECTOR_SORT_FOR_COLLECTION,
            NO_VECTOR_LINE),
        Arguments.of(
            "sort without $hybrid: $lexical, collection without a lexical index",
            """
            {"$lexical": "cows"}
            """,
            Collection.VECTORIZE_NO_LEXICAL,
            SchemaException.class,
            SchemaException.Code.LEXICAL_NOT_ENABLED_FOR_COLLECTION,
            NO_LEXICAL_INDEX_LINE));
  }

  // ===========================================================================================
  // Rerank service
  // ===========================================================================================

  @ParameterizedTest(name = "{0}")
  @MethodSource("rerankServiceErrorCases")
  void rejectsRerankService(
      String description,
      String options,
      Collection collection,
      Class<? extends APIException> exceptionClass,
      ErrorCode<?> code)
      throws Exception {
    assertPlanFails(description, command(VECTOR_SORT, options), collection, exceptionClass, code);
  }

  static Stream<Arguments> rerankServiceErrorCases() {
    return Stream.of(
        Arguments.of(
            "collection without reranking, no rerank option",
            RERANK_OPTIONS,
            Collection.VECTOR_NO_RERANK,
            RequestException.class,
            RequestException.Code.UNSUPPORTED_RERANKING_COMMAND),
        Arguments.of(
            "rerank option empty",
            """
            {"rerankQuery": "q", "rerankOn": "body", "rerank": {}}
            """,
            Collection.VECTOR_LEXICAL,
            RequestException.class,
            RequestException.Code.INVALID_RERANK_OVERRIDE),
        Arguments.of(
            "collection model is end of life",
            RERANK_OPTIONS,
            Collection.VECTOR_LEXICAL_EOL_MODEL,
            SchemaException.class,
            SchemaException.Code.END_OF_LIFE_AI_MODEL));
  }

  @Test
  void usesRerankOptionWhenCollectionHasNoReranking() throws Exception {
    var options =
            """
        {"rerankQuery": "q", "rerankOn": "body",
         "rerank": {"provider": "nvidia", "modelName": "%s"}}
        """
            .formatted(TestConstants.RERANK_MODEL);

    var plan =
        FindAndRerankPlanner.plan(
            command(VECTOR_SORT, options), commandContext(Collection.VECTOR_NO_RERANK));

    assertThat(plan.rerankStep().rerankServiceDef().provider()).isEqualTo("nvidia");
    assertThat(plan.rerankStep().rerankServiceDef().modelName())
        .isEqualTo(TestConstants.RERANK_MODEL);
  }

  // ===========================================================================================
  // Reranking credentials
  // ===========================================================================================

  @ParameterizedTest(name = "{0}")
  @MethodSource("authenticationTypes")
  void usesCredentialsOfUserForAnyProvider(
      String description, Map<AuthenticationType, AuthenticationConfig> supportedAuthentications)
      throws Exception {
    var userCredentials = new RerankingCredentials(TEST_CONSTANTS.TENANT, "user-key");
    var commandContext = commandContext(supportedAuthentications);
    when(commandContext.requestContext().getRerankingCredentials())
        .thenReturn(Optional.of(userCredentials));

    var plan = FindAndRerankPlanner.plan(command(VECTOR_SORT, RERANK_OPTIONS), commandContext);

    assertThat(plan.rerankStep().rerankingCredentials()).as(description).isEqualTo(userCredentials);
  }

  static Stream<Arguments> authenticationTypes() {
    return Stream.of(
        Arguments.of("NONE enabled", Map.of(AuthenticationType.NONE, ENABLED)),
        Arguments.of("only HEADER enabled", HEADER_ONLY));
  }

  @Test
  void usesAuthTokenWhenProviderSupportsNone() throws Exception {
    var commandContext = commandContext(Map.of(AuthenticationType.NONE, ENABLED));

    var plan = FindAndRerankPlanner.plan(command(VECTOR_SORT, RERANK_OPTIONS), commandContext);

    assertThat(plan.rerankStep().rerankingCredentials())
        .isEqualTo(new RerankingCredentials(TEST_CONSTANTS.TENANT, TEST_CONSTANTS.AUTH_TOKEN));
  }

  /** The request has an auth token, so these cases fail if the planner sends it to the provider. */
  @ParameterizedTest(name = "{0}")
  @MethodSource("authenticationTypesThatNeedKey")
  void rejectsMissingKey(
      String description, Map<AuthenticationType, AuthenticationConfig> supportedAuthentications)
      throws Exception {
    assertMissingKey(
        description,
        command(VECTOR_SORT, RERANK_OPTIONS),
        commandContext(supportedAuthentications),
        "nvidia");
  }

  static Stream<Arguments> authenticationTypesThatNeedKey() {
    return Stream.of(
        Arguments.of("NONE disabled, HEADER enabled", HEADER_ONLY),
        Arguments.of("NONE not in the config", Map.of(AuthenticationType.HEADER, ENABLED)),
        Arguments.of("no authentication types", Map.of()));
  }

  @Test
  void rejectsMissingKeyWhenRequestHasNoAuthToken() throws Exception {
    var commandContext = commandContext(Map.of(AuthenticationType.NONE, ENABLED));
    when(commandContext.requestContext().authToken()).thenReturn("");

    assertMissingKey(
        "no auth token", command(VECTOR_SORT, RERANK_OPTIONS), commandContext, "nvidia");
  }

  /**
   * The provider of the collection accepts the auth token, but the provider of the rerank option
   * does not, so the command needs a key.
   */
  @Test
  void rejectsMissingKeyForProviderOfRerankOption() throws Exception {
    var model =
        rerankingModelConfig(TestConstants.RERANK_MODEL, ApiModelSupport.SupportStatus.SUPPORTED);
    var providers = new HashMap<>(rerankingProvidersConfig("nvidia", true, model).providers());
    providers.putAll(rerankingProvidersConfig("external", true, HEADER_ONLY, model).providers());
    var commandContext = commandContext(Collection.VECTOR_LEXICAL);
    when(commandContext.rerankingProviderFactory().getRerankingConfig())
        .thenReturn(new RerankingProvidersConfigImpl(providers));
    var options =
            """
        {"rerankQuery": "q", "rerankOn": "body",
         "rerank": {"provider": "external", "modelName": "%s"}}
        """
            .formatted(TestConstants.RERANK_MODEL);

    assertMissingKey(
        "provider of the rerank option", command(VECTOR_SORT, options), commandContext, "external");
  }

  // ===========================================================================================
  // Options
  // ===========================================================================================

  @ParameterizedTest(name = "{0}")
  @MethodSource("optionErrorCases")
  void rejectsOptions(
      String description,
      String options,
      String projection,
      Class<? extends APIException> exceptionClass,
      ErrorCode<?> code)
      throws Exception {
    assertPlanFails(
        description,
        command(VECTOR_SORT, options, projection),
        Collection.VECTOR_LEXICAL,
        exceptionClass,
        code);
  }

  static Stream<Arguments> optionErrorCases() {
    return Stream.of(
        Arguments.of(
            "no rerankQuery, and no $vectorize text to use instead",
            """
            {"rerankOn": "body"}
            """,
            null,
            RequestException.class,
            RequestException.Code.MISSING_RERANK_QUERY_TEXT),
        Arguments.of(
            "no rerankOn, and no $vectorize field to rerank on",
            """
            {"rerankQuery": "q"}
            """,
            null,
            RequestException.class,
            RequestException.Code.MISSING_RERANK_ON),
        Arguments.of(
            "rerankOn blank, and no $vectorize field to rerank on",
            """
            {"rerankQuery": "q", "rerankOn": "   "}
            """,
            null,
            RequestException.class,
            RequestException.Code.MISSING_RERANK_ON),
        Arguments.of(
            "rerankOn is not a valid path",
            """
            {"rerankQuery": "q", "rerankOn": "a&b"}
            """,
            null,
            UpdateException.class,
            UpdateException.Code.UNSUPPORTED_UPDATE_OPERATION_PATH),
        Arguments.of(
            "projection is not valid",
            RERANK_OPTIONS,
            """
            {"$foo": 1}
            """,
            ProjectionException.class,
            ProjectionException.Code.UNSUPPORTED_PROJECTION_PARAM));
  }

  /**
   * A $vector sort, a field sort and no sort have no text to rerank with and no field to rerank on,
   * so the command must set rerankQuery and rerankOn.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("sortWithoutRerankDefaultsCases")
  void rejectsSortWithoutRerankDefaultsWhenOptionIsMissing(
      String description, String sort, String options, RequestException.Code code)
      throws Exception {
    assertPlanFails(
        description,
        command(sort, options),
        Collection.VECTORIZE_LEXICAL,
        RequestException.class,
        code);
  }

  static Stream<Arguments> sortWithoutRerankDefaultsCases() {
    var vectorSort =
        """
        {"$vector": [0.1, 0.2, 0.3]}
        """;
    var fieldSort =
        """
        {"age": -1}
        """;
    var noRerankQuery =
        """
        {"rerankOn": "body"}
        """;
    var noRerankOn =
        """
        {"rerankQuery": "q"}
        """;
    return Stream.of(
        Arguments.of(
            "$vector sort, no rerankQuery",
            vectorSort,
            noRerankQuery,
            RequestException.Code.MISSING_RERANK_QUERY_TEXT),
        Arguments.of(
            "$vector sort, no rerankOn",
            vectorSort,
            noRerankOn,
            RequestException.Code.MISSING_RERANK_ON),
        Arguments.of(
            "field sort, no rerankQuery",
            fieldSort,
            noRerankQuery,
            RequestException.Code.MISSING_RERANK_QUERY_TEXT),
        Arguments.of(
            "field sort, no rerankOn",
            fieldSort,
            noRerankOn,
            RequestException.Code.MISSING_RERANK_ON),
        Arguments.of(
            "no sort, no rerankQuery",
            null,
            noRerankQuery,
            RequestException.Code.MISSING_RERANK_QUERY_TEXT),
        Arguments.of(
            "no sort, no rerankOn", null, noRerankOn, RequestException.Code.MISSING_RERANK_ON));
  }

  /** hybridLimits outside the bounds in the config, the error names the field and the value. */
  @ParameterizedTest(name = "{0}")
  @MethodSource("hybridLimitsErrorCases")
  void rejectsHybridLimitsOutsideBounds(String description, String options, String fieldAndValue)
      throws Exception {
    var ex =
        assertPlanFails(
            description,
            command(VECTOR_SORT, options),
            Collection.VECTOR_LEXICAL,
            RequestException.class,
            RequestException.Code.COMMAND_FIELD_VALUE_INVALID);

    assertThat(ex)
        .as(description)
        .hasMessageContaining(fieldAndValue)
        .hasMessageContaining("must be between 1 and 100 (inclusive)");
  }

  static Stream<Arguments> hybridLimitsErrorCases() {
    return Stream.of(
        Arguments.of(
            "$vector limit above the max",
            """
            {"rerankQuery": "q", "rerankOn": "body",
             "hybridLimits": {"$vector": 101, "$lexical": 50}}
            """,
            "Command field 'hybridLimits.$vector' value 101 not valid"),
        Arguments.of(
            "$lexical limit above the max",
            """
            {"rerankQuery": "q", "rerankOn": "body",
             "hybridLimits": {"$vector": 50, "$lexical": 101}}
            """,
            "Command field 'hybridLimits.$lexical' value 101 not valid"),
        Arguments.of(
            "one limit for both legs below the min",
            """
            {"rerankQuery": "q", "rerankOn": "body", "hybridLimits": 0}
            """,
            "Command field 'hybridLimits.$vector' value 0 not valid"));
  }

  /** hybridLimits can only be used with a $hybrid sort, whatever its value is. */
  @ParameterizedTest(name = "{0}")
  @MethodSource("hybridLimitsWithoutHybridSortCases")
  void rejectsHybridLimitsWithoutHybridSort(String description, String sort, String options)
      throws Exception {
    assertPlanFails(
        description,
        command(sort, options),
        Collection.VECTORIZE_LEXICAL,
        RequestException.class,
        RequestException.Code.UNSUPPORTED_HYBRID_LIMITS_WITHOUT_HYBRID_SORT);
  }

  static Stream<Arguments> hybridLimitsWithoutHybridSortCases() {
    var hybridLimits =
        """
        {"rerankQuery": "q", "rerankOn": "body", "hybridLimits": 30}
        """;
    return Stream.of(
        Arguments.of("$vectorize sort", SINGLE_LEG_SORT, hybridLimits),
        Arguments.of(
            "$vector sort",
            """
            {"$vector": [0.1, 0.2, 0.3]}
            """,
            hybridLimits),
        Arguments.of(
            "$lexical sort",
            """
            {"$lexical": "cows"}
            """,
            hybridLimits),
        Arguments.of(
            "field sort",
            """
            {"age": -1}
            """,
            hybridLimits),
        Arguments.of("no sort", null, hybridLimits),
        Arguments.of(
            "sort empty",
            """
            {}
            """,
            hybridLimits),
        Arguments.of(
            "sort null",
            """
            null
            """,
            hybridLimits),
        Arguments.of(
            "hybridLimits for each leg",
            SINGLE_LEG_SORT,
            """
            {"rerankQuery": "q", "rerankOn": "body",
             "hybridLimits": {"$vector": 30, "$lexical": 30}}
            """),
        Arguments.of(
            "hybridLimits outside the bounds",
            SINGLE_LEG_SORT,
            """
            {"rerankQuery": "q", "rerankOn": "body", "hybridLimits": 101}
            """),
        Arguments.of(
            "hybridLimits and rerankCandidateLimit",
            SINGLE_LEG_SORT,
            """
            {"rerankQuery": "q", "rerankOn": "body", "hybridLimits": 30,
             "rerankCandidateLimit": 50}
            """));
  }

  /** rerankCandidateLimit cannot be used with a $hybrid sort, whatever its value is. */
  @ParameterizedTest(name = "{0}")
  @MethodSource("rerankCandidateLimitWithHybridSortCases")
  void rejectsRerankCandidateLimitWithHybridSort(String description, String sort, String options)
      throws Exception {
    assertPlanFails(
        description,
        command(sort, options),
        Collection.VECTORIZE_LEXICAL,
        RequestException.class,
        RequestException.Code.UNSUPPORTED_RERANK_CANDIDATE_LIMIT_WITH_HYBRID_SORT);
  }

  static Stream<Arguments> rerankCandidateLimitWithHybridSortCases() {
    var hybridText =
        """
        {"$hybrid": "cheese"}
        """;
    return Stream.of(
        Arguments.of("$hybrid text", hybridText, rerankCandidateLimitOptions("50")),
        Arguments.of(
            "$hybrid object",
            """
            {"$hybrid": {"$vectorize": "cheese", "$lexical": "cows"}}
            """,
            rerankCandidateLimitOptions("50")),
        Arguments.of(
            "rerankCandidateLimit outside the bounds",
            hybridText,
            rerankCandidateLimitOptions("101")),
        Arguments.of(
            "rerankCandidateLimit and hybridLimits",
            hybridText,
            """
            {"rerankQuery": "q", "rerankOn": "body", "hybridLimits": 30,
             "rerankCandidateLimit": 50}
            """));
  }

  /**
   * rerankCandidateLimit outside the bounds in the config, the error names the field and the value.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("rerankCandidateLimitErrorCases")
  void rejectsRerankCandidateLimitOutsideBounds(
      String description, String limit, String fieldAndValue) throws Exception {
    var ex =
        assertPlanFails(
            description,
            command(SINGLE_LEG_SORT, rerankCandidateLimitOptions(limit)),
            Collection.VECTORIZE_LEXICAL,
            RequestException.class,
            RequestException.Code.COMMAND_FIELD_VALUE_INVALID);

    assertThat(ex)
        .as(description)
        .hasMessageContaining(fieldAndValue)
        .hasMessageContaining("must be between 1 and 100 (inclusive)");
  }

  static Stream<Arguments> rerankCandidateLimitErrorCases() {
    return Stream.of(
        Arguments.of(
            "below the min", "0", "Command field 'rerankCandidateLimit' value 0 not valid"),
        Arguments.of("negative", "-5", "Command field 'rerankCandidateLimit' value -5 not valid"),
        Arguments.of(
            "above the max", "101", "Command field 'rerankCandidateLimit' value 101 not valid"));
  }

  /**
   * A rerankCandidateLimit inside the bounds is the read limit of the one read of a sort without
   * $hybrid. When the option is not set the read uses the default from the config.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("validRerankCandidateLimitCases")
  void usesRerankCandidateLimitAsReadLimitOfSortWithoutHybrid(
      String description, String sort, String limit, FindAndRerankPlan.ReadPlan read)
      throws Exception {
    var plan =
        FindAndRerankPlanner.plan(
            command(sort, rerankCandidateLimitOptions(limit)),
            commandContext(Collection.VECTORIZE_LEXICAL));

    assertThat(plan.reads()).as(description).containsExactly(read);
  }

  static Stream<Arguments> validRerankCandidateLimitCases() {
    return Stream.of(
        Arguments.of("at the min of the bounds", SINGLE_LEG_SORT, "1", vectorizeRead(1)),
        Arguments.of("inside the bounds", SINGLE_LEG_SORT, "50", vectorizeRead(50)),
        Arguments.of("at the max of the bounds", SINGLE_LEG_SORT, "100", vectorizeRead(100)),
        Arguments.of(
            "null, the option is not set",
            SINGLE_LEG_SORT,
            "null",
            vectorizeRead(DEFAULT_CANDIDATE_LIMIT)),
        Arguments.of(
            "$vector sort",
            """
            {"$vector": [0.1, 0.2, 0.3]}
            """,
            "50",
            vectorRead(50)),
        Arguments.of(
            "$lexical sort",
            """
            {"$lexical": "cows"}
            """,
            "50",
            lexicalRead("cows", 50)),
        Arguments.of(
            "field sort",
            """
            {"age": -1}
            """,
            "50",
            filterRead(List.of(new FieldSortExpression("age", false)), 50)),
        Arguments.of("no sort", null, "100", filterRead(List.of(), 100)),
        Arguments.of(
            "no sort, null, the option is not set",
            null,
            "null",
            filterRead(List.of(), DEFAULT_CANDIDATE_LIMIT)));
  }

  @Test
  void usesVectorizeTextWhenRerankOptionsAreBlank() throws Exception {
    var plan =
        FindAndRerankPlanner.plan(
            command(
                """
                {"$hybrid": {"$vectorize": "cheese"}}
                """,
                """
                {"rerankQuery": "   ", "rerankOn": "  "}
                """),
            commandContext(Collection.VECTORIZE_NO_LEXICAL));

    assertThat(plan.rerankStep().rerankingQuery().query()).isEqualTo("cheese");
    assertThat(plan.rerankStep().rerankingQuery().source())
        .isEqualTo(RerankingQuery.Source.VECTORIZE);
    assertThat(plan.rerankStep().passageLocator().path()).isEqualTo(VECTOR_EMBEDDING_TEXT_FIELD);
  }

  /**
   * The rerank query and the field to rerank on for a sort without $hybrid: the rerankQuery and
   * rerankOn options when they are not blank, otherwise the text and the field of the sort.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("sortWithoutHybridRerankCases")
  void usesRerankOptionsOrSortTextForSortWithoutHybrid(
      String description,
      String sort,
      String options,
      Collection collection,
      String query,
      RerankingQuery.Source source,
      String rerankField)
      throws Exception {
    var rerankStep =
        FindAndRerankPlanner.plan(command(sort, options), commandContext(collection)).rerankStep();

    assertThat(rerankStep.rerankingQuery().query()).as("%s: query", description).isEqualTo(query);
    assertThat(rerankStep.rerankingQuery().source())
        .as("%s: source of the query", description)
        .isEqualTo(source);
    assertThat(rerankStep.passageLocator().path())
        .as("%s: field to rerank on", description)
        .isEqualTo(rerankField);
  }

  static Stream<Arguments> sortWithoutHybridRerankCases() {
    var vectorizeSort =
        """
        {"$vectorize": "cheese"}
        """;
    var lexicalSort =
        """
        {"$lexical": "cows"}
        """;
    var blankOptions =
        """
        {"rerankQuery": "   ", "rerankOn": "  "}
        """;
    return Stream.of(
        Arguments.of(
            "$vectorize, no options",
            vectorizeSort,
            null,
            Collection.VECTORIZE_NO_LEXICAL,
            "cheese",
            RerankingQuery.Source.VECTORIZE,
            VECTOR_EMBEDDING_TEXT_FIELD),
        Arguments.of(
            "$vectorize, blank options",
            vectorizeSort,
            blankOptions,
            Collection.VECTORIZE_NO_LEXICAL,
            "cheese",
            RerankingQuery.Source.VECTORIZE,
            VECTOR_EMBEDDING_TEXT_FIELD),
        Arguments.of(
            "$vectorize, options",
            vectorizeSort,
            RERANK_OPTIONS,
            Collection.VECTORIZE_NO_LEXICAL,
            "q",
            RerankingQuery.Source.OPTIONS,
            "body"),
        Arguments.of(
            "$lexical, no options",
            lexicalSort,
            null,
            Collection.VECTORIZE_LEXICAL,
            "cows",
            RerankingQuery.Source.LEXICAL,
            LEXICAL_CONTENT_FIELD),
        Arguments.of(
            "$lexical, blank options",
            lexicalSort,
            blankOptions,
            Collection.VECTORIZE_LEXICAL,
            "cows",
            RerankingQuery.Source.LEXICAL,
            LEXICAL_CONTENT_FIELD),
        Arguments.of(
            "$lexical, options",
            lexicalSort,
            RERANK_OPTIONS,
            Collection.VECTORIZE_LEXICAL,
            "q",
            RerankingQuery.Source.OPTIONS,
            "body"),
        Arguments.of(
            "$vector, options",
            """
            {"$vector": [0.1, 0.2, 0.3]}
            """,
            RERANK_OPTIONS,
            Collection.VECTOR_LEXICAL,
            "q",
            RerankingQuery.Source.OPTIONS,
            "body"),
        Arguments.of(
            "field sort, options",
            """
            {"age": -1}
            """,
            RERANK_OPTIONS,
            Collection.VECTORIZE_LEXICAL,
            "q",
            RerankingQuery.Source.OPTIONS,
            "body"),
        Arguments.of(
            "no sort, options",
            null,
            RERANK_OPTIONS,
            Collection.VECTORIZE_LEXICAL,
            "q",
            RerankingQuery.Source.OPTIONS,
            "body"));
  }

  // ===========================================================================================
  // Error order
  // ===========================================================================================

  /**
   * The one error order the planner keeps on purpose, see the NOTE in {@link
   * FindAndRerankPlanner#plan}: the options are checked before the reads are planned. This command
   * has no rerank query and a $hybrid sort with no value, it fails for the rerank query.
   */
  @Test
  void reportsMissingRerankQueryBeforeHybridSortWithNoValue() throws Exception {
    assertPlanFails(
        "no rerank query and an empty $hybrid sort",
        command(
            """
            {"$hybrid": ""}
            """,
            """
            {"rerankOn": "body"}
            """),
        Collection.VECTOR_LEXICAL,
        RequestException.class,
        RequestException.Code.MISSING_RERANK_QUERY_TEXT);
  }

  /**
   * A command with no sort and no options, see GH #2057. No sort reads with the filter leg, which
   * has no default rerank query, so the command fails for the rerank query.
   */
  @Test
  void reportsMissingRerankQueryForNoSortAndNoOptions() throws Exception {
    assertPlanFails(
        "no sort and no options",
        command(null, null),
        Collection.VECTORIZE_LEXICAL,
        RequestException.class,
        RequestException.Code.MISSING_RERANK_QUERY_TEXT);
  }

  // ===========================================================================================
  // Whole plan
  // ===========================================================================================

  @Test
  void plansHybridTextWithDefaults() throws Exception {
    var plan =
        FindAndRerankPlanner.plan(
            command(
                """
                {"$hybrid": " cheese "}
                """,
                null),
            commandContext(Collection.VECTORIZE_LEXICAL));

    var vectorizeColumn =
        TEST_CONSTANTS
            .VECTORIZE_LEXICAL_RERANK_COLLECTION_SCHEMA_OBJECT
            .vectorConfig()
            .getColumnDefinition(VECTOR_EMBEDDING_TEXT_FIELD)
            .orElseThrow();
    assertThat(plan.vectorizeStep())
        .isEqualTo(
            new FindAndRerankPlan.VectorizeStep(
                "cheese", vectorizeColumn.vectorSize(), vectorizeColumn.vectorizeDefinition()));
    assertThat(plan.reads())
        .containsExactlyInAnyOrder(
            vectorizeRead(DEFAULT_READ_LIMIT), lexicalRead("cheese", DEFAULT_READ_LIMIT));

    var rerankStep = plan.rerankStep();
    assertThat(rerankStep.rerankServiceDef())
        .isEqualTo(
            new CollectionRerankDef.RerankServiceDef(
                "nvidia", TestConstants.RERANK_MODEL, null, null));
    assertThat(rerankStep.rerankingQuery().query()).isEqualTo("cheese");
    assertThat(rerankStep.rerankingQuery().source()).isEqualTo(RerankingQuery.Source.VECTORIZE);
    assertThat(rerankStep.passageLocator().path()).isEqualTo(VECTOR_EMBEDDING_TEXT_FIELD);
    assertThat(rerankStep.limit()).isEqualTo(OperationsConfig.DEFAULT_FIND_AND_RERANK_LIMIT);
    assertThat(plan.includeScores()).isFalse();
    assertThat(plan.includeSortVector()).isFalse();
  }

  @Test
  void plansVectorWithOptions() throws Exception {
    var plan =
        FindAndRerankPlanner.plan(
            command(
                """
                {"$hybrid": {"$vector": [0.1, 0.2, 0.3], "$lexical": "cows"}}
                """,
                """
                {"rerankQuery": "q", "rerankOn": "body", "limit": 5,
                 "hybridLimits": {"$vector": 20, "$lexical": 30},
                 "includeScores": true, "includeSortVector": true}
                """),
            commandContext(Collection.VECTOR_LEXICAL));

    assertThat(plan.vectorizeStep()).isNull();
    assertThat(plan.reads()).containsExactlyInAnyOrder(vectorRead(20), lexicalRead("cows", 30));

    var rerankStep = plan.rerankStep();
    assertThat(rerankStep.rerankingQuery().query()).isEqualTo("q");
    assertThat(rerankStep.rerankingQuery().source()).isEqualTo(RerankingQuery.Source.OPTIONS);
    assertThat(rerankStep.passageLocator().path()).isEqualTo("body");
    assertThat(rerankStep.limit()).isEqualTo(5);
    assertThat(plan.includeScores()).isTrue();
    assertThat(plan.includeSortVector()).isTrue();
  }

  /** A $lexical sort runs on a collection without vector and has nothing to vectorize. */
  @Test
  void plansLexicalWithDefaults() throws Exception {
    var plan =
        FindAndRerankPlanner.plan(
            command(
                """
                {"$lexical": " cows "}
                """,
                null),
            commandContext(Collection.LEXICAL_NO_VECTOR));

    assertThat(plan.vectorizeStep()).isNull();
    assertThat(plan.reads()).containsExactly(lexicalRead("cows", DEFAULT_CANDIDATE_LIMIT));

    var rerankStep = plan.rerankStep();
    assertThat(rerankStep.rerankServiceDef())
        .isEqualTo(
            new CollectionRerankDef.RerankServiceDef(
                "nvidia", TestConstants.RERANK_MODEL, null, null));
    assertThat(rerankStep.rerankingQuery().query()).isEqualTo("cows");
    assertThat(rerankStep.rerankingQuery().source()).isEqualTo(RerankingQuery.Source.LEXICAL);
    assertThat(rerankStep.passageLocator().path()).isEqualTo(LEXICAL_CONTENT_FIELD);
    assertThat(rerankStep.limit()).isEqualTo(OperationsConfig.DEFAULT_FIND_AND_RERANK_LIMIT);
    assertThat(plan.includeScores()).isFalse();
    assertThat(plan.includeSortVector()).isFalse();
  }

  /** A field sort runs on a collection without vector and has nothing to vectorize. */
  @Test
  void plansFieldSortWithOptions() throws Exception {
    var plan =
        FindAndRerankPlanner.plan(
            command(
                """
                {"age": -1}
                """,
                """
                {"rerankQuery": "who loves cheese?", "rerankOn": "food", "limit": 5,
                 "rerankCandidateLimit": 70, "includeScores": true, "includeSortVector": true}
                """),
            commandContext(Collection.LEXICAL_NO_VECTOR));

    assertThat(plan.vectorizeStep()).isNull();
    assertThat(plan.reads())
        .containsExactly(filterRead(List.of(new FieldSortExpression("age", false)), 70));

    var rerankStep = plan.rerankStep();
    assertThat(rerankStep.rerankServiceDef())
        .isEqualTo(
            new CollectionRerankDef.RerankServiceDef(
                "nvidia", TestConstants.RERANK_MODEL, null, null));
    assertThat(rerankStep.rerankingQuery().query()).isEqualTo("who loves cheese?");
    assertThat(rerankStep.rerankingQuery().source()).isEqualTo(RerankingQuery.Source.OPTIONS);
    assertThat(rerankStep.passageLocator().path()).isEqualTo("food");
    assertThat(rerankStep.limit()).isEqualTo(5);
    assertThat(plan.includeScores()).isTrue();
    assertThat(plan.includeSortVector()).isTrue();
  }

  // ===========================================================================================
  // Helpers / no more tests below
  // ===========================================================================================

  /** Asserts planning fails because the provider needs a key and the request does not have one. */
  private static void assertMissingKey(
      String description,
      FindAndRerankCommand command,
      CommandContext<CollectionSchemaObject> commandContext,
      String provider) {
    var ex =
        assertThrowsExactly(
            SchemaException.class,
            () -> FindAndRerankPlanner.plan(command, commandContext),
            description);

    assertThat(ex.code)
        .as(description)
        .isEqualTo(SchemaException.Code.RERANKING_PROVIDER_AUTHENTICATION_KEY_NOT_PROVIDED.name());
    assertThat(ex.body)
        .as(description)
        .contains("The reranking provider is: %s.".formatted(provider))
        .contains("The header for the API key is: reranking-api-key.");
  }

  /** Asserts planning fails with the exception and code, returns the exception for more checks. */
  private APIException assertPlanFails(
      String description,
      FindAndRerankCommand command,
      Collection collection,
      Class<? extends APIException> exceptionClass,
      ErrorCode<?> code) {
    var commandContext = commandContext(collection);

    var ex =
        assertThrowsExactly(
            exceptionClass, () -> FindAndRerankPlanner.plan(command, commandContext), description);
    assertThat(ex.code).as(description).isEqualTo(code.name());
    return ex;
  }

  private FindAndRerankCommand command(String sort, String options) throws Exception {
    return command(sort, options, null);
  }

  /** Options with a rerank query, a field to rerank on and the rerankCandidateLimit. */
  private static String rerankCandidateLimitOptions(String limit) {
    return
        """
        {"rerankQuery": "q", "rerankOn": "body", "rerankCandidateLimit": %s}
        """
        .formatted(limit);
  }

  /** A findAndRerank command, a <code>null</code> sort, options or projection is left out. */
  private FindAndRerankCommand command(String sort, String options, String projection)
      throws Exception {
    var fields = new ArrayList<String>();
    if (sort != null) {
      fields.add("\"sort\": " + sort);
    }
    if (projection != null) {
      fields.add("\"projection\": " + projection);
    }
    if (options != null) {
      fields.add("\"options\": " + options);
    }
    return objectMapper.readValue(
        "{\"findAndRerank\": {" + String.join(", ", fields) + "}}", FindAndRerankCommand.class);
  }

  private CommandContext<CollectionSchemaObject> commandContext(Collection collection) {
    var commandContext =
        TEST_CONSTANTS.collectionContext(
            CommandName.FIND_AND_RERANK, schema(collection), commandConfig());

    // a real providers config, so rerank overrides are validated the same way as in production
    var modelStatus =
        collection == Collection.VECTOR_LEXICAL_EOL_MODEL
            ? ApiModelSupport.SupportStatus.END_OF_LIFE
            : ApiModelSupport.SupportStatus.SUPPORTED;
    when(commandContext.rerankingProviderFactory().getRerankingConfig())
        .thenReturn(
            rerankingProvidersConfig(
                "nvidia", true, rerankingModelConfig(TestConstants.RERANK_MODEL, modelStatus)));
    return commandContext;
  }

  /** A context where the provider of the collection has these authentication types. */
  private CommandContext<CollectionSchemaObject> commandContext(
      Map<AuthenticationType, AuthenticationConfig> supportedAuthentications) {
    var commandContext = commandContext(Collection.VECTOR_LEXICAL);
    when(commandContext.rerankingProviderFactory().getRerankingConfig())
        .thenReturn(
            rerankingProvidersConfig(
                "nvidia",
                true,
                supportedAuthentications,
                rerankingModelConfig(
                    TestConstants.RERANK_MODEL, ApiModelSupport.SupportStatus.SUPPORTED)));
    return commandContext;
  }

  /**
   * The config the planner reads: the default bounds of hybridLimits, the default bounds of
   * rerankCandidateLimit with {@link #DEFAULT_CANDIDATE_LIMIT} as the default, and the default
   * limit.
   */
  private static CommandConfig commandConfig() {
    var hybridLimitBounds =
        new IntConfigWithBounds(
            RerankingConstants.HybridSearchLimits.MIN,
            RerankingConstants.HybridSearchLimits.DEFAULT,
            RerankingConstants.HybridSearchLimits.MAX);
    var operationsConfig = mock(OperationsConfig.class);
    when(operationsConfig.hybridSearchVectorLimit()).thenReturn(hybridLimitBounds);
    when(operationsConfig.hybridSearchLexicalLimit()).thenReturn(hybridLimitBounds);
    when(operationsConfig.rerankCandidateLimit())
        .thenReturn(
            new IntConfigWithBounds(
                RerankingConstants.RerankCandidateLimits.MIN,
                DEFAULT_CANDIDATE_LIMIT,
                RerankingConstants.RerankCandidateLimits.MAX));
    when(operationsConfig.defaultFindAndRerankLimit())
        .thenReturn(OperationsConfig.DEFAULT_FIND_AND_RERANK_LIMIT);

    var commandConfig = mock(CommandConfig.class);
    when(commandConfig.get(OperationsConfig.class)).thenReturn(operationsConfig);
    return commandConfig;
  }

  private CollectionSchemaObject schema(Collection collection) {
    return switch (collection) {
      case VECTORIZE_LEXICAL -> TEST_CONSTANTS.VECTORIZE_LEXICAL_RERANK_COLLECTION_SCHEMA_OBJECT;
      case VECTORIZE_NO_LEXICAL -> TEST_CONSTANTS.VECTORIZE_RERANK_COLLECTION_SCHEMA_OBJECT;
      case VECTOR_LEXICAL, VECTOR_LEXICAL_EOL_MODEL ->
          TEST_CONSTANTS.VECTOR_LEXICAL_RERANK_COLLECTION_SCHEMA_OBJECT;
      case LEXICAL_NO_VECTOR -> TEST_CONSTANTS.COLLECTION_SCHEMA_OBJECT;
      case VECTOR_NO_RERANK -> TEST_CONSTANTS.VECTOR_COLLECTION_SCHEMA_OBJECT;
      case AGE_INDEXED -> TEST_CONSTANTS.AGE_INDEXED_RERANK_COLLECTION_SCHEMA_OBJECT;
    };
  }

  /** A read with the vector from the vectorize step. */
  private static FindAndRerankPlan.ReadPlan vectorizeRead(int readLimit) {
    return new FindAndRerankPlan.VectorizeReadPlan(readLimit);
  }

  /** A read with {@link #VECTOR}. */
  private static FindAndRerankPlan.ReadPlan vectorRead(int readLimit) {
    return new FindAndRerankPlan.VectorReadPlan(new VectorSortExpression(VECTOR), readLimit);
  }

  private static FindAndRerankPlan.ReadPlan lexicalRead(String lexicalText, int readLimit) {
    return new FindAndRerankPlan.LexicalReadPlan(new LexicalSortExpression(lexicalText), readLimit);
  }

  private static FindAndRerankPlan.ReadPlan filterRead(
      List<FieldSortExpression> sorts, int readLimit) {
    return new FindAndRerankPlan.FilterReadPlan(sorts, readLimit);
  }

  /** The collection configs the cases run against. */
  private enum Collection {
    /** vector, vectorize, lexical and rerank */
    VECTORIZE_LEXICAL,
    /** vector, vectorize and rerank, no lexical index */
    VECTORIZE_NO_LEXICAL,
    /** vector without vectorize, lexical and rerank */
    VECTOR_LEXICAL,
    /** Same schema as VECTOR_LEXICAL, the providers config says the collection model is EOL. */
    VECTOR_LEXICAL_EOL_MODEL,
    /** lexical and rerank, no vector */
    LEXICAL_NO_VECTOR,
    /** vector without vectorize, no lexical index, rerank disabled */
    VECTOR_NO_RERANK,
    /** lexical and rerank, no vector, only the age field is indexed */
    AGE_INDEXED
  }
}
