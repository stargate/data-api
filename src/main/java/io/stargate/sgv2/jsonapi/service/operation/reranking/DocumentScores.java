package io.stargate.sgv2.jsonapi.service.operation.reranking;

import java.util.Objects;

/** */
public class DocumentScores implements Comparable<DocumentScores> {

  public static final DocumentScores EMPTY =
      new DocumentScores(
          Score.EMPTY_RERANK_SCORE,
          Score.EMPTY_VECTOR_SCORE,
          Rank.EMPTY_VECTOR_RANK,
          Rank.EMPTY_BM25_RANK,
          Rank.EMPTY_FILTER_RANK,
          Score.RRFScore.EMPTY_RRF);

  private Score vectorScore;
  private Score rerankScore;
  private Score.RRFScore rrfScore;
  private Rank vectorRank;
  private Rank bm25Rank;
  private Rank filterRank;

  private DocumentScores(
      Score rerankScore,
      Score vectorScore,
      Rank vectorRank,
      Rank bm25Rank,
      Rank filterRank,
      Score.RRFScore rrfScore) {
    this.rerankScore = rerankScore;
    this.vectorScore = vectorScore;
    this.vectorRank = vectorRank;
    this.bm25Rank = bm25Rank;
    this.filterRank = filterRank;
    this.rrfScore = rrfScore;
  }

  static DocumentScores fromBm25Read(int rank) {
    return new DocumentScores(
        Score.EMPTY_RERANK_SCORE,
        Score.EMPTY_VECTOR_SCORE,
        Rank.EMPTY_VECTOR_RANK,
        Rank.bm25Rank(rank),
        Rank.EMPTY_FILTER_RANK,
        Score.RRFScore.create(rank));
  }

  static DocumentScores fromVectorRead(float similarity, int rank) {
    return new DocumentScores(
        Score.EMPTY_RERANK_SCORE,
        Score.vectorScore(similarity),
        Rank.vectorRank(rank),
        Rank.EMPTY_BM25_RANK,
        Rank.EMPTY_FILTER_RANK,
        Score.RRFScore.create(rank));
  }

  /** When we did a ANN read, but do not have the similarity score */
  static DocumentScores fromVectorRead(int rank) {
    return new DocumentScores(
        Score.EMPTY_RERANK_SCORE,
        Score.EMPTY_VECTOR_SCORE,
        Rank.vectorRank(rank),
        Rank.EMPTY_BM25_RANK,
        Rank.EMPTY_FILTER_RANK,
        Score.RRFScore.create(rank));
  }

  /**
   * When we did a read with only a filter and optional field sorts. The document gets the filter
   * rank, and an RRF score for that rank. The RRF score keeps documents with the same rerank score
   * in the user's sort order, e.g. <code>{"age": -1}</code>.
   */
  static DocumentScores fromFilterRead(int rank) {
    return new DocumentScores(
        Score.EMPTY_RERANK_SCORE,
        Score.EMPTY_VECTOR_SCORE,
        Rank.EMPTY_VECTOR_RANK,
        Rank.EMPTY_BM25_RANK,
        Rank.filterRank(rank),
        Score.RRFScore.create(rank));
  }

  static DocumentScores fromReranking(float rerank) {
    return new DocumentScores(
        Score.rerankScore(rerank),
        Score.EMPTY_VECTOR_SCORE,
        Rank.EMPTY_VECTOR_RANK,
        Rank.EMPTY_BM25_RANK,
        Rank.EMPTY_FILTER_RANK,
        Score.RRFScore.EMPTY_RRF);
  }

  public DocumentScores merge(DocumentScores other) {
    Objects.requireNonNull(other, "Other must not be null");

    return new DocumentScores(
        rerankScore.merge(other.rerankScore),
        vectorScore.merge(other.vectorScore),
        vectorRank.merge(other.vectorRank),
        bm25Rank.merge(other.bm25Rank),
        filterRank.merge(other.filterRank),
        rrfScore.merge(other.rrfScore));
  }

  /**
   * Returns the {@link DocumentScoresDesc} to describe the scores in the response of an API call. A
   * score or rank that does not exist is null.
   */
  public DocumentScoresDesc scoresDesc() {
    return new DocumentScoresDesc(
        rerankScore.exists() ? rerankScore.score() : null,
        vectorScore.exists() ? vectorScore.score() : null,
        vectorRank.exists() ? vectorRank.rank() : null,
        bm25Rank.exists() ? bm25Rank.rank() : null,
        filterRank.exists() ? filterRank.rank() : null,
        rrfScore.exists() ? rrfScore.score() : null);
  }

  Score rerank() {
    return rerankScore;
  }

  Score vector() {
    return vectorScore;
  }

  Rank vectorRank() {
    return vectorRank;
  }

  Rank bm25Rank() {
    return bm25Rank;
  }

  Rank filterRank() {
    return filterRank;
  }

  Score.RRFScore rrf() {
    return rrfScore;
  }

  /**
   * Sorts based on the {@link #rerank} score and then using the {@link #rrf} score if they are they
   * same.
   *
   * <p>NOTE: this sorts in descending order, larger scores are better
   */
  @Override
  public int compareTo(DocumentScores other) {

    Objects.requireNonNull(other, "Other must not be null");
    var rerankCompare = rerankScore.compareTo(other.rerankScore);
    if (rerankCompare != 0) {
      return rerankCompare;
    }

    return rrfScore.compareTo(other.rrfScore);
  }

  @Override
  public String toString() {
    return "DocumentScores{"
        + "rerankScore="
        + rerankScore
        + ", vectorScore="
        + vectorScore
        + ", rrfScore="
        + rrfScore
        + ", vectorRank="
        + vectorRank
        + ", bm25Rank="
        + bm25Rank
        + ", filterRank="
        + filterRank
        + '}';
  }
}
