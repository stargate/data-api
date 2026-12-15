package io.stargate.sgv2.jsonapi.api.model.command.clause.sort;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.stargate.sgv2.jsonapi.api.model.command.clause.sort.SortExpression2.FieldSortExpression;
import io.stargate.sgv2.jsonapi.api.model.command.clause.sort.SortExpression2.LexicalSortExpression;
import io.stargate.sgv2.jsonapi.api.model.command.clause.sort.SortExpression2.VectorSortExpression;
import io.stargate.sgv2.jsonapi.api.model.command.clause.sort.SortExpression2.VectorizeSortExpression;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Tests for {@link SortExpression#from(SortExpression2)}: each kind of {@link SortExpression2}
 * becomes a sort expression with the same path and values, and no values of the other kinds.
 */
class SortExpressionTest {

  @Test
  void fromVectorizeSortHasTheText() {
    var sort2 = new VectorizeSortExpression("cheese");
    var expression = SortExpression.from(sort2);

    assertThat(expression.getPath()).isEqualTo(sort2.path());
    assertThat(expression.getVectorize()).isEqualTo(sort2.text());
    assertThat(expression.hasVector()).isFalse();
    assertThat(expression.getLexicalQuery()).isNull();
  }

  @Test
  void fromVectorSortHasTheVector() {
    var sort2 = new VectorSortExpression(new float[] {0.1f, 0.2f});
    var expression = SortExpression.from(sort2);

    assertThat(expression.getPath()).isEqualTo(sort2.path());
    assertThat(expression.getVector()).containsExactly(sort2.vector());
    assertThat(expression.hasVectorize()).isFalse();
    assertThat(expression.getLexicalQuery()).isNull();
  }

  @Test
  void fromLexicalSortHasTheText() {
    var sort2 = new LexicalSortExpression("cows");
    var expression = SortExpression.from(sort2);

    assertThat(expression.getPath()).isEqualTo(sort2.path());
    assertThat(expression.getLexicalQuery()).isEqualTo(sort2.text());
    assertThat(expression.isLexicalSort()).isTrue();
    assertThat(expression.hasVector()).isFalse();
    assertThat(expression.hasVectorize()).isFalse();
  }

  @ParameterizedTest(name = "ascending={0}")
  @ValueSource(booleans = {true, false})
  void fromFieldSortHasThePathAndTheOrder(boolean ascending) {
    var sort2 = new FieldSortExpression("address.city", ascending);
    var expression = SortExpression.from(sort2);

    assertThat(expression.getPath()).isEqualTo(sort2.path());
    assertThat(expression.isAscending()).isEqualTo(sort2.ascending());
    assertThat(expression.hasVector()).isFalse();
    assertThat(expression.hasVectorize()).isFalse();
    assertThat(expression.getLexicalQuery()).isNull();
  }

  @Test
  void fromRejectsNull() {
    assertThatThrownBy(() -> SortExpression.from(null))
        .isExactlyInstanceOf(NullPointerException.class)
        .hasMessage("expression must not be null");
  }
}
