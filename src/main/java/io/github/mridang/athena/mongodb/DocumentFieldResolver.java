package io.github.mridang.athena.mongodb;

import com.amazonaws.athena.connector.lambda.data.FieldResolver;
import org.apache.arrow.vector.types.Types;
import org.apache.arrow.vector.types.pojo.Field;
import org.bson.Document;
import org.jetbrains.annotations.Nullable;

/** Reads nested values out of BSON documents when Arrow writes structs and lists. */
final class DocumentFieldResolver implements FieldResolver {

  static final FieldResolver INSTANCE = new DocumentFieldResolver();

  private DocumentFieldResolver() {
    //
  }

  @Override
  public @Nullable Object getFieldValue(Field field, Object value) {
    if (value instanceof Document document) {
      return TypeUtils.coerce(field, document.get(field.getName()));
    }
    throw new IllegalArgumentException(
        "Expected a document for field "
            + field.getName()
            + " of type "
            + Types.getMinorTypeForArrowType(field.getType()));
  }
}
