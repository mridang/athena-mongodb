package io.github.mridang.athena.mongodb;

import java.util.ArrayList;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.arrow.vector.types.Types.MinorType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.bson.BsonTimestamp;
import org.bson.Document;
import org.jetbrains.annotations.Nullable;

/**
 * Infers an Arrow schema from sampled documents. Types are widened in the way Spark widens them:
 * integers become longs, integers and longs become doubles, nulls take the type of any other
 * sample, structs are merged, and irreconcilable types become strings.
 */
public final class SchemaInferrer {

  private final Map<String, Field> fields = new LinkedHashMap<>();

  /** Creates a schema with no columns. */
  public SchemaInferrer() {
    //
  }

  /**
   * Adds one sampled document to the schema.
   *
   * @param document the sampled document
   */
  public void add(Document document) {
    document.forEach(
        (key, value) -> {
          Field incoming = infer(key, value);
          fields.merge(key, incoming, SchemaInferrer::merge);
        });
  }

  /**
   * Returns the columns seen so far.
   *
   * @return the columns, in the order they were first seen
   */
  public List<Field> fields() {
    return fields.values().stream().map(SchemaInferrer::resolveNulls).toList();
  }

  private static Field infer(String name, @Nullable Object value) {
    if (value == null) {
      return leaf(name, MinorType.NULL);
    } else if (value instanceof Integer) {
      return leaf(name, MinorType.INT);
    } else if (value instanceof Long) {
      return leaf(name, MinorType.BIGINT);
    } else if (value instanceof Boolean) {
      return leaf(name, MinorType.BIT);
    } else if (value instanceof Float) {
      return leaf(name, MinorType.FLOAT4);
    } else if (value instanceof Double) {
      return leaf(name, MinorType.FLOAT8);
    } else if (value instanceof Date || value instanceof BsonTimestamp) {
      return leaf(name, MinorType.DATEMILLI);
    } else if (value instanceof List<?> list) {
      Field element = leaf("", MinorType.NULL);
      for (Object item : list) {
        element = merge(element, infer("", item));
      }
      return nested(name, MinorType.LIST, List.of(element));
    } else if (value instanceof Document document) {
      List<Field> children = new ArrayList<>();
      document.forEach((key, child) -> children.add(infer(key, child)));
      return nested(name, MinorType.STRUCT, children);
    }
    return leaf(name, MinorType.VARCHAR);
  }

  private static Field merge(Field left, Field right) {
    MinorType a = typeOf(left);
    MinorType b = typeOf(right);
    String name = left.getName();
    if (a == MinorType.NULL) {
      return right;
    }
    if (b == MinorType.NULL) {
      return left;
    }
    if (a == b && a == MinorType.LIST) {
      return nested(name, a, List.of(merge(left.getChildren().get(0), right.getChildren().get(0))));
    }
    if (a == b && a == MinorType.STRUCT) {
      Map<String, Field> children = new LinkedHashMap<>();
      left.getChildren().forEach(child -> children.put(child.getName(), child));
      right
          .getChildren()
          .forEach(child -> children.merge(child.getName(), child, SchemaInferrer::merge));
      return nested(name, a, List.copyOf(children.values()));
    }
    if (a == b) {
      return left;
    }
    if (isNumeric(a) && isNumeric(b)) {
      boolean integral = isIntegral(a) && isIntegral(b);
      return leaf(name, integral ? MinorType.BIGINT : MinorType.FLOAT8);
    }
    return leaf(name, MinorType.VARCHAR);
  }

  private static Field resolveNulls(Field field) {
    MinorType type = typeOf(field);
    if (type == MinorType.NULL) {
      return leaf(field.getName(), MinorType.VARCHAR);
    }
    if (type == MinorType.LIST || type == MinorType.STRUCT) {
      return nested(
          field.getName(),
          type,
          field.getChildren().stream().map(SchemaInferrer::resolveNulls).toList());
    }
    return field;
  }

  private static boolean isIntegral(MinorType type) {
    return type == MinorType.INT || type == MinorType.BIGINT;
  }

  private static boolean isNumeric(MinorType type) {
    return isIntegral(type) || type == MinorType.FLOAT4 || type == MinorType.FLOAT8;
  }

  private static MinorType typeOf(Field field) {
    return org.apache.arrow.vector.types.Types.getMinorTypeForArrowType(field.getType());
  }

  private static Field leaf(String name, MinorType type) {
    return new Field(name, FieldType.nullable(type.getType()), null);
  }

  private static Field nested(String name, MinorType type, List<Field> children) {
    return new Field(name, FieldType.nullable(type.getType()), children);
  }
}
