package io.github.mridang.athena.mongodb;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import java.util.stream.Stream;
import org.apache.arrow.vector.types.Types;
import org.apache.arrow.vector.types.Types.MinorType;
import org.apache.arrow.vector.types.pojo.Field;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class SchemaInferrerTest {

  static Stream<Arguments> widenings() {
    return Stream.of(
        Arguments.of(1, 2, MinorType.INT),
        Arguments.of(1, 2L, MinorType.BIGINT),
        Arguments.of(1, 2.5d, MinorType.FLOAT8),
        Arguments.of(2L, 2.5d, MinorType.FLOAT8),
        Arguments.of(null, 2, MinorType.INT),
        Arguments.of(2, null, MinorType.INT),
        Arguments.of(null, null, MinorType.VARCHAR),
        Arguments.of(true, 2, MinorType.VARCHAR),
        Arguments.of("a", 2, MinorType.VARCHAR));
  }

  @ParameterizedTest
  @MethodSource("widenings")
  void widens(Object first, Object second, MinorType expected) {
    SchemaInferrer inferrer = new SchemaInferrer();
    inferrer.add(new Document("v", first));
    inferrer.add(new Document("v", second));
    assertEquals(expected, typeOf(inferrer.fields().get(0)));
  }

  @Test
  void mergesStructs() {
    SchemaInferrer inferrer = new SchemaInferrer();
    inferrer.add(new Document("v", new Document("a", 1)));
    inferrer.add(new Document("v", new Document("b", "x")));
    assertEquals(
        List.of("a", "b"),
        inferrer.fields().get(0).getChildren().stream().map(Field::getName).toList());
  }

  @Test
  void widensListElements() {
    SchemaInferrer inferrer = new SchemaInferrer();
    inferrer.add(new Document("v", List.of(1, 2.5d)));
    assertEquals(MinorType.FLOAT8, typeOf(inferrer.fields().get(0).getChildren().get(0)));
  }

  @Test
  void emptyListsBecomeListsOfStrings() {
    SchemaInferrer inferrer = new SchemaInferrer();
    inferrer.add(new Document("v", List.of()));
    assertEquals(MinorType.VARCHAR, typeOf(inferrer.fields().get(0).getChildren().get(0)));
  }

  private static MinorType typeOf(Field field) {
    return Types.getMinorTypeForArrowType(field.getType());
  }
}
