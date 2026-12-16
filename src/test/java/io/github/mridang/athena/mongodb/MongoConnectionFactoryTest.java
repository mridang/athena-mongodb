package io.github.mridang.athena.mongodb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;

import com.mongodb.ReadPreference;
import com.mongodb.Tag;
import com.mongodb.TagSet;
import com.mongodb.client.MongoClient;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class MongoConnectionFactoryTest {

  private static final String URI = "mongodb://localhost:1";

  private static MongoConnectionFactory factory(Map<String, String> env, Optional<String> zone) {
    return new MongoConnectionFactory(env, () -> zone);
  }

  @Test
  void reusesTheClientForAConnectionString() {
    MongoConnectionFactory factory = factory(Map.of(), Optional.empty());
    assertSame(factory.getOrCreate(URI), factory.getOrCreate(URI));
  }

  @Test
  void replacesClientsAfterACheckpoint() {
    MongoConnectionFactory factory = factory(Map.of(), Optional.empty());
    MongoClient before = factory.getOrCreate(URI);
    factory.beforeCheckpoint(null);
    assertNotSame(before, factory.getOrCreate(URI));
  }

  @Test
  void prefersMembersInTheSameZone() {
    assertEquals(
        ReadPreference.nearest(List.of(new TagSet(new Tag("zone", "use1-az1")), new TagSet())),
        factory(Map.of("AZ_TAG_KEY", "zone"), Optional.of("use1-az1"))
            .settings(URI)
            .getReadPreference());
  }

  @Test
  void mapsTheZoneIdToTheTagValue() {
    assertEquals(
        ReadPreference.nearest(
            List.of(new TagSet(new Tag("availabilityZone", "us-east-1a")), new TagSet())),
        factory(
                Map.of("AZ_TAG_KEY", "availabilityZone", "AZ_TAG_VALUES", "use1-az1=us-east-1a"),
                Optional.of("use1-az1"))
            .settings(URI)
            .getReadPreference());
  }

  @Test
  void keepsTheDefaultWhenTheZoneIsUnknown() {
    assertEquals(
        ReadPreference.primary(),
        factory(Map.of("AZ_TAG_KEY", "zone"), Optional.empty()).settings(URI).getReadPreference());
  }

  @Test
  void keepsTheDefaultWhenNoTagKeyIsSet() {
    assertEquals(
        ReadPreference.primary(),
        factory(Map.of(), Optional.of("use1-az1")).settings(URI).getReadPreference());
  }
}
