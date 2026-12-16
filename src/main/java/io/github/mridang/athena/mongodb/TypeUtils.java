package io.github.mridang.athena.mongodb;

import java.math.BigDecimal;
import java.util.Date;
import org.apache.arrow.vector.types.Types;
import org.apache.arrow.vector.types.pojo.Field;
import org.bson.BsonTimestamp;
import org.bson.types.Decimal128;
import org.bson.types.ObjectId;
import org.jetbrains.annotations.Nullable;

/** Coerces BSON values into the type of the Arrow column that receives them. */
public final class TypeUtils {

  private TypeUtils() {
    //
  }

  /**
   * Coerces a value into the type of a column. A value that has no representation in a numeric
   * column becomes null.
   *
   * @param field the receiving column
   * @param value the value read from MongoDB
   * @return the coerced value
   */
  public static @Nullable Object coerce(Field field, @Nullable Object value) {
    if (value == null) {
      return null;
    }
    if (value instanceof ObjectId) {
      return value.toString();
    }
    Types.MinorType type = Types.getMinorTypeForArrowType(field.getType());
    BigDecimal number = number(value);
    return switch (type) {
      case VARCHAR -> String.valueOf(value);
      case FLOAT8 -> number == null ? null : (Object) number.doubleValue();
      case FLOAT4 -> number == null ? null : (Object) number.floatValue();
      case INT -> fits(number, Integer.SIZE) ? (Object) number.intValue() : null;
      case BIGINT -> fits(number, Long.SIZE) ? (Object) number.longValue() : null;
      case DATEMILLI ->
          value instanceof BsonTimestamp time ? new Date(time.getTime() * 1_000L) : value;
      default -> value;
    };
  }

  private static boolean fits(@Nullable BigDecimal number, int bits) {
    return number != null && number.toBigInteger().bitLength() < bits;
  }

  private static @Nullable BigDecimal number(Object value) {
    if (value instanceof Decimal128 decimal) {
      return decimal.isNaN() || decimal.isInfinite() ? null : decimal.bigDecimalValue();
    }
    try {
      return new BigDecimal(value.toString());
    } catch (NumberFormatException e) {
      return null;
    }
  }
}
