package io.github.mridang.athena.mongodb;

import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Maps tenant-specific collections such as {@code orders_42} onto a single table.
 *
 * <p>Patterns are separated by semicolons. A placeholder such as {@code orders_{{tenant}}} matches
 * alphanumeric text, names the table {@code orders_tenant} and exposes {@code tenant} as a column.
 */
public final class GlobHandler {

  private static final Pattern PLACEHOLDER = Pattern.compile("\\{\\{(.*?)}}");

  private final List<Glob> globs;

  /**
   * Parses the given configuration.
   *
   * @param config semicolon separated patterns, possibly empty
   */
  public GlobHandler(String config) {
    this.globs =
        Arrays.stream(config.split(";"))
            .map(String::trim)
            .filter(pattern -> !pattern.isEmpty())
            .map(Glob::of)
            .toList();
  }

  /**
   * Returns the table under which a collection is exposed.
   *
   * @param collection the name of the collection
   * @return the table name
   */
  public String tableFor(String collection) {
    return match(collection).map(Glob::table).orElse(collection);
  }

  /**
   * Says whether a collection is part of a table.
   *
   * @param table the name of the table
   * @param collection the name of the collection
   * @return true if the collection holds rows of the table
   */
  public boolean belongsTo(String table, String collection) {
    return tableFor(collection).equalsIgnoreCase(table);
  }

  /**
   * Returns the columns that a table derives from its collection names.
   *
   * @param table the name of the table
   * @return the column names, empty for ordinary tables
   */
  public Set<String> fieldsOf(String table) {
    return globs.stream()
        .filter(glob -> glob.table().equalsIgnoreCase(table))
        .findFirst()
        .map(glob -> glob.regex().namedGroups().keySet())
        .orElse(Collections.emptySet());
  }

  /**
   * Extracts the values that a collection name carries.
   *
   * @param collection the name of the collection
   * @return placeholder names mapped to their values
   */
  public Map<String, String> valuesOf(String collection) {
    Map<String, String> values = new LinkedHashMap<>();
    match(collection)
        .ifPresent(
            glob -> {
              Matcher matcher = glob.regex().matcher(collection);
              if (matcher.matches()) {
                glob.regex()
                    .namedGroups()
                    .keySet()
                    .forEach(name -> values.put(name, matcher.group(name)));
              }
            });
    return Collections.unmodifiableMap(values);
  }

  private Optional<Glob> match(String collection) {
    return globs.stream().filter(glob -> glob.regex().matcher(collection).matches()).findFirst();
  }

  private record Glob(String table, Pattern regex) {
    static Glob of(String pattern) {
      return new Glob(
          PLACEHOLDER.matcher(pattern).replaceAll("$1"),
          Pattern.compile(
              PLACEHOLDER.matcher(pattern).replaceAll("(?<$1>[a-zA-Z0-9]+?)"),
              Pattern.CASE_INSENSITIVE));
    }
  }
}
