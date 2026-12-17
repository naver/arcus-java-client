package net.spy.memcached.transcoders;

import java.io.UnsupportedEncodingException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import net.spy.memcached.CachedData;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Test the Kryo serializing transcoder.
 */
class KryoSerializingTranscoderTest {

  private KryoSerializingTranscoder tc;

  @BeforeEach
  void setUp() {
    tc = KryoSerializingTranscoder.forKV().build();
  }

  @Test
  void testValidCharacterSet() {
    tc.setCharset(StandardCharsets.UTF_16.name());
    assertEquals(StandardCharsets.UTF_16.name(), tc.getCharset());
  }

  @Test
  void testInvalidCharacterSet() {
    try {
      tc.setCharset("INVALID_CHARSET");
      fail("Expected a RuntimeException");
    } catch (RuntimeException e) {
      assertInstanceOf(UnsupportedEncodingException.class, e.getCause());
    }
  }

  @Test
  void testSetCompressionThreshold() {
    tc.setCompressionThreshold(1024);
    String data = repeat('a', 2000);

    CachedData cd = tc.encode(data);
    assertEquals(data, tc.decode(cd));
    assertEquals(TranscoderUtils.COMPRESSED, cd.getFlags());
  }

  @Test
  void testMaxSize() {
    KryoSerializingTranscoder customTc = KryoSerializingTranscoder.forKV()
        .maxSize(1024)
        .build();
    assertEquals(1024, customTc.getMaxSize());
  }

  @Test
  void testPrimitivesUseSpecialFlags() {
    assertRoundTrip("kryo", 0);
    assertRoundTrip(Long.MAX_VALUE, TranscoderUtils.SPECIAL_LONG);
    assertRoundTrip(Integer.MAX_VALUE, TranscoderUtils.SPECIAL_INT);
    assertRoundTrip(true, TranscoderUtils.SPECIAL_BOOLEAN);
    assertRoundTrip((byte) 1, TranscoderUtils.SPECIAL_BYTE);
    assertRoundTrip(1.5f, TranscoderUtils.SPECIAL_FLOAT);
    assertRoundTrip(1.5d, TranscoderUtils.SPECIAL_DOUBLE);
    assertRoundTrip(new Date(30), TranscoderUtils.SPECIAL_DATE);

    // assertEquals compares arrays by reference, so check byte[] separately.
    byte[] bytes = {1, 2, 3};
    CachedData data = tc.encode(bytes);
    assertEquals(TranscoderUtils.SPECIAL_BYTEARRAY, data.getFlags());
    assertArrayEquals(bytes, (byte[]) tc.decode(data));
  }

  private void assertRoundTrip(Object value, int expectedFlags) {
    CachedData data = tc.encode(value);
    assertEquals(expectedFlags, data.getFlags());
    assertEquals(value, tc.decode(data));
  }

  @Test
  void testUnregisteredPojoWithCollections() {
    TestPojo sample = TestPojo.sample();
    CachedData cd = tc.encode(sample);
    assertEquals(TranscoderUtils.SERIALIZED, cd.getFlags());
    assertPojoEquals(sample, tc.decode(cd));
  }

  @Test
  void testRegisteredPojo() {
    KryoSerializingTranscoder registered = KryoSerializingTranscoder.forKV()
        .register(TestPojo.class, 100)
        .build();
    TestPojo sample = TestPojo.sample();
    assertPojoEquals(sample, registered.decode(registered.encode(sample)));
  }

  @Test
  void testSomethingBigger() {
    // Larger than the initial 4 KB Output buffer.
    List<Date> dates = new ArrayList<>();
    for (int i = 0; i < 1024; i++) {
      dates.add(new Date());
    }
    assertEquals(dates, tc.decode(tc.encode(dates)));
  }

  @Test
  void testCompressedObject() {
    TestPojo sample = TestPojo.sample();
    sample.name = repeat('x', 200);
    tc.setCompressionThreshold(8);

    CachedData cd = tc.encode(sample);
    assertEquals(TranscoderUtils.SERIALIZED | TranscoderUtils.COMPRESSED, cd.getFlags());
    assertPojoEquals(sample, tc.decode(cd));
  }

  @Test
  void testFieldAddedOrRemoved() {
    KryoSerializingTranscoder oldVersion = KryoSerializingTranscoder.forKV()
        .register(V1.class, 200)
        .build();
    KryoSerializingTranscoder newVersion = KryoSerializingTranscoder.forKV()
        .register(V2.class, 200)
        .build();
    V1 v1 = new V1();
    v1.name = "old";
    v1.removed = 7;

    V2 v2 = (V2) newVersion.decode(oldVersion.encode(v1));
    assertEquals("old", v2.name);
    assertEquals(0L, v2.added);
  }

  @Test
  void testEnumReordered() {
    KryoSerializingTranscoder oldVersion = KryoSerializingTranscoder.forKV()
        .register(Color.class, 300)
        .build();
    KryoSerializingTranscoder newVersion = KryoSerializingTranscoder.forKV()
        .register(ColorReordered.class, 300)
        .build();
    assertEquals(ColorReordered.GREEN, newVersion.decode(oldVersion.encode(Color.GREEN)));
  }

  @Test
  void testRegistrationConflictWithKryoThrows() {
    // ID 1 is used by Kryo for String.
    assertThrows(IllegalArgumentException.class,
        () -> KryoSerializingTranscoder.forKV().register(TestPojo.class, 1).build());
    // String is already registered by Kryo.
    assertThrows(IllegalArgumentException.class,
        () -> KryoSerializingTranscoder.forKV().register(String.class, 100).build());
  }

  @Test
  void testForceKryoSerializationForCollection() {
    KryoSerializingTranscoder ctc = KryoSerializingTranscoder.forCollection()
        .forceKryoSerializationForCollection()
        .build();
    CachedData cd = ctc.encode("text");
    assertEquals(TranscoderUtils.SERIALIZED, cd.getFlags());
    assertEquals("text", ctc.decode(cd));
  }

  @Test
  void testEncodeNull() {
    assertThrows(NullPointerException.class, () -> tc.encode(null));
  }

  @Test
  void testUndecodeableSerialized() {
    CachedData cd = new CachedData(TranscoderUtils.SERIALIZED,
        "invalid kryo data".getBytes(), tc.getMaxSize());
    assertNull(tc.decode(cd));
  }

  @Test
  void testReferences() {
    KryoSerializingTranscoder transcoder = KryoSerializingTranscoder.forKV()
        .references(true)
        .build();

    Node a = new Node();
    Node b = new Node();
    a.next = b;
    b.next = a;
    List<Node> nodes = new ArrayList<>();
    nodes.add(a);
    nodes.add(b);

    CachedData data = transcoder.encode(nodes);

    @SuppressWarnings("unchecked")
    List<Node> decoded = (List<Node>) transcoder.decode(data);
    assertNotNull(decoded);

    Node decodedA = decoded.get(0);
    Node decodedB = decoded.get(1);
    assertSame(decodedB, decodedA.next);
    assertSame(decodedA, decodedB.next);
  }

  private static void assertPojoEquals(TestPojo expected, Object actual) {
    assertNotNull(actual);
    TestPojo result = (TestPojo) actual;
    assertEquals(expected.name, result.name);
    assertEquals(expected.age, result.age);
    assertEquals(expected.color, result.color);
    assertEquals(expected.tags, result.tags);
    assertEquals(expected.scores, result.scores);
  }

  private static String repeat(char c, int count) {
    char[] chars = new char[count];
    Arrays.fill(chars, c);
    return new String(chars);
  }

  enum Color {
    RED,
    GREEN,
  }

  enum ColorReordered {
    GREEN,
    RED,
  }

  static class TestPojo {
    private String name;
    private int age;
    private Color color;
    private List<String> tags;
    private Map<String, Long> scores;

    static TestPojo sample() {
      TestPojo pojo = new TestPojo();
      pojo.name = "kim";
      pojo.age = 30;
      pojo.color = Color.GREEN;
      pojo.tags = Arrays.asList("korea", "seoul");
      pojo.scores = new HashMap<>();
      pojo.scores.put("math", 100L);
      return pojo;
    }
  }

  static class V1 {
    private String name;
    private int removed;
  }

  static class V2 {
    private String name;
    private long added;
  }

  static class Node {
    private Node next;
  }
}
