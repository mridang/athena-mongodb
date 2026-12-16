package io.github.mridang.athena.mongodb;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.math.BigDecimal;
import java.util.Date;
import java.util.stream.Stream;
import org.apache.arrow.vector.types.Types.MinorType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.bson.BsonTimestamp;
import org.bson.types.Decimal128;
import org.bson.types.ObjectId;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class TypeUtilsTest {

  static Stream<Arguments> coercions() {
    return Stream.of(
        Arguments.of(MinorType.VARCHAR, 4, "4"),
        Arguments.of(
            MinorType.VARCHAR,
            new ObjectId("65f000000000000000000001"),
            "65f000000000000000000001"),
        Arguments.of(MinorType.FLOAT8, 4L, 4.0d),
        Arguments.of(MinorType.FLOAT8, new Decimal128(new BigDecimal("1.5")), 1.5d),
        Arguments.of(MinorType.FLOAT4, 1.5d, 1.5f),
        Arguments.of(MinorType.INT, 4.9d, 4),
        Arguments.of(MinorType.BIGINT, 4, 4L),
        Arguments.of(MinorType.BIGINT, "not a number", null),
        Arguments.of(MinorType.FLOAT8, Decimal128.NaN, null),
        Arguments.of(MinorType.DATEMILLI, new BsonTimestamp(2, 0), new Date(2000)),
        Arguments.of(MinorType.BIT, true, true),
        Arguments.of(MinorType.INT, null, null));
  }

  @ParameterizedTest
  @MethodSource("coercions")
  void coerces(MinorType type, Object value, Object expected) {
    Field field = new Field("f", FieldType.nullable(type.getType()), null);
    assertEquals(expected, TypeUtils.coerce(field, value));
  }

  @org.junit.jupiter.api.Test
  void doesNotWrapValuesThatOverflowTheColumn() {
    org.junit.jupiter.api.Assertions.assertNull(
        TypeUtils.coerce(
            org.apache.arrow.vector.types.pojo.Field.nullable(
                "n", org.apache.arrow.vector.types.Types.MinorType.INT.getType()),
            3_000_000_000L));
    org.junit.jupiter.api.Assertions.assertNull(
        TypeUtils.coerce(
            org.apache.arrow.vector.types.pojo.Field.nullable(
                "n", org.apache.arrow.vector.types.Types.MinorType.BIGINT.getType()),
            new org.bson.types.Decimal128(new java.math.BigDecimal("99999999999999999999"))));
  }
}
