package io.stargate.sgv2.jsonapi.service.operation.reranking;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;
import io.stargate.sgv2.jsonapi.config.constants.DocumentConstants;

/** Description of the {@link DocumentScores} to be used when returning them on the API. */
public class DocumentScoresDesc {

  private final Scores scores;

  public DocumentScoresDesc(
      Float rerank,
      Float vector,
      Integer vectorRank,
      Integer bm25Rank,
      Integer filterRank,
      Float rrfScore) {
    this.scores = new Scores(rerank, vector, vectorRank, bm25Rank, filterRank, rrfScore);
  }

  @JsonProperty(DocumentConstants.Fields.SCORES_FIELD)
  public Scores scores() {
    return scores;
  }

  /**
   * The scores and ranks of a document. A score or rank is null when the document does not have it.
   */
  @JsonPropertyOrder({
    DocumentConstants.Fields.RERANK_FIELD,
    DocumentConstants.Fields.VECTOR_EMBEDDING_FIELD
  })
  public record Scores(
      @JsonProperty(DocumentConstants.Fields.RERANK_FIELD) Float rerank,
      @JsonProperty(DocumentConstants.Fields.VECTOR_EMBEDDING_FIELD) Float vector,
      @JsonProperty("$vectorRank") Integer vectorRank,
      @JsonProperty("$bm25Rank") Integer bm25Rank,
      @JsonProperty("$filterRank") Integer filterRank,
      @JsonProperty("$rrf") Float rrf) {}
}
