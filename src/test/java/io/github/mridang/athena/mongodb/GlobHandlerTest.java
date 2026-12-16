package io.github.mridang.athena.mongodb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

class GlobHandlerTest {

  private final GlobHandler globs = new GlobHandler("orders_{{tenant}};events_{{shop}}_{{year}}");

  @Test
  void mapsTenantCollectionsToOneTable() {
    assertEquals("orders_tenant", globs.tableFor("orders_42"));
  }

  @Test
  void leavesOtherCollectionsAlone() {
    assertEquals("users", globs.tableFor("users"));
  }

  @Test
  void leavesEverythingAloneWithoutConfiguration() {
    assertEquals("orders_42", new GlobHandler("").tableFor("orders_42"));
  }

  @Test
  void knowsWhichCollectionsBelongToATable() {
    assertTrue(globs.belongsTo("orders_tenant", "orders_7"));
  }

  @Test
  void rejectsCollectionsOfAnotherTable() {
    assertFalse(globs.belongsTo("orders_tenant", "events_a_2026"));
  }

  @Test
  void exposesPlaceholdersAsColumns() {
    assertEquals(Set.of("shop", "year"), globs.fieldsOf("events_shop_year"));
  }

  @Test
  void hasNoColumnsForOrdinaryTables() {
    assertEquals(Set.of(), globs.fieldsOf("users"));
  }

  @Test
  void extractsValuesFromTheName() {
    assertEquals(Map.of("shop", "acme", "year", "2026"), globs.valuesOf("events_acme_2026"));
  }
}
