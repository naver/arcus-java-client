package net.spy.memcached.transcoders;

import java.util.Date;
import java.util.HashMap;
import java.util.Map;

import net.spy.memcached.CachedData;
import net.spy.memcached.compat.SpyObject;
import net.spy.memcached.transcoders.compression.CompressionCodec;
import net.spy.memcached.transcoders.compression.GZIPCompressionCodec;

import com.esotericsoftware.kryo.kryo5.Kryo;
import com.esotericsoftware.kryo.kryo5.Registration;
import com.esotericsoftware.kryo.kryo5.io.Input;
import com.esotericsoftware.kryo.kryo5.io.Output;
import com.esotericsoftware.kryo.kryo5.objenesis.strategy.StdInstantiatorStrategy;
import com.esotericsoftware.kryo.kryo5.serializers.CompatibleFieldSerializer;
import com.esotericsoftware.kryo.kryo5.serializers.EnumNameSerializer;
import com.esotericsoftware.kryo.kryo5.util.DefaultInstantiatorStrategy;
import com.esotericsoftware.kryo.kryo5.util.Pool;

import static net.spy.memcached.transcoders.TranscoderUtils.COMPRESSED;
import static net.spy.memcached.transcoders.TranscoderUtils.SERIALIZED;
import static net.spy.memcached.transcoders.TranscoderUtils.SPECIAL_BOOLEAN;
import static net.spy.memcached.transcoders.TranscoderUtils.SPECIAL_BYTE;
import static net.spy.memcached.transcoders.TranscoderUtils.SPECIAL_BYTEARRAY;
import static net.spy.memcached.transcoders.TranscoderUtils.SPECIAL_DATE;
import static net.spy.memcached.transcoders.TranscoderUtils.SPECIAL_DOUBLE;
import static net.spy.memcached.transcoders.TranscoderUtils.SPECIAL_FLOAT;
import static net.spy.memcached.transcoders.TranscoderUtils.SPECIAL_INT;
import static net.spy.memcached.transcoders.TranscoderUtils.SPECIAL_LONG;
import static net.spy.memcached.transcoders.TranscoderUtils.SPECIAL_MASK;

/**
 * Transcoder that serializes and deserializes objects with Kryo.
 */
public final class KryoSerializingTranscoder extends SpyObject implements Transcoder<Object> {

  private static final int KRYO_POOL_SIZE = 1024;
  private static final int OUTPUT_POOL_SIZE = 512;
  private static final int INITIAL_BUFFER_SIZE = 4096;
  private static final int MAX_POOLED_BUFFER_SIZE = 64 * 1024;

  private final Map<Integer, Class<?>> registrations;
  private final ClassLoader classLoader;
  private final int maxSize;
  private final CompressionCodec compressionCodec;
  private final TranscoderUtils tu;
  private final boolean isCollection;
  private final boolean forceKryoSerializeForCollection;
  private final boolean references;
  private final Pool<Kryo> kryoPool;
  private final Pool<Output> outputPool;

  private KryoSerializingTranscoder(Map<Integer, Class<?>> registrations,
                                    ClassLoader classLoader, int maxSize,
                                    CompressionCodec compressionCodec,
                                    boolean isCollection,
                                    boolean forceKryoSerializeForCollection,
                                    boolean references) {
    this.registrations = new HashMap<>(registrations);
    this.classLoader = classLoader;
    this.maxSize = maxSize;
    this.compressionCodec = compressionCodec;
    this.tu = new TranscoderUtils(true);
    this.isCollection = isCollection;
    this.forceKryoSerializeForCollection = forceKryoSerializeForCollection;
    this.references = references;
    this.kryoPool = new Pool<Kryo>(true, false, KRYO_POOL_SIZE) {
      @Override
      protected Kryo create() {
        return createKryo();
      }
    };
    this.outputPool = new Pool<Output>(true, false, OUTPUT_POOL_SIZE) {
      @Override
      protected Output create() {
        // No upper bound. The size is checked by maxSize after compression.
        return new Output(INITIAL_BUFFER_SIZE, -1);
      }
    };

    // Check the class invariant that createKryo() always succeeds,
    // so an invalid registration fails in build(). The instance is reused by the pool.
    kryoPool.free(createKryo());
  }

  /**
   * Create a builder for a transcoder that stores key-value items.
   */
  public static Builder forKV() {
    return new Builder().forKV();
  }

  /**
   * Create a builder for a transcoder that stores collection elements.
   * Values are not compressed.
   */
  public static Builder forCollection() {
    return new Builder().forCollection();
  }

  @Override
  public CachedData encode(Object o) {
    if (o == null) {
      throw new NullPointerException("Can't encode null");
    }

    byte[] b;
    int flags = 0;

    if (isCollection && forceKryoSerializeForCollection) {
      b = serialize(o);
      flags |= SERIALIZED;
      return new CachedData(flags, b, getMaxSize());
    }

    if (o instanceof String) {
      b = tu.encodeString((String) o);
    } else if (o instanceof Long) {
      b = tu.encodeLong((Long) o);
      flags |= SPECIAL_LONG;
    } else if (o instanceof Integer) {
      b = tu.encodeInt((Integer) o);
      flags |= SPECIAL_INT;
    } else if (o instanceof Boolean) {
      b = tu.encodeBoolean((Boolean) o);
      flags |= SPECIAL_BOOLEAN;
    } else if (o instanceof Date) {
      b = tu.encodeLong(((Date) o).getTime());
      flags |= SPECIAL_DATE;
    } else if (o instanceof Byte) {
      b = tu.encodeByte((Byte) o);
      flags |= SPECIAL_BYTE;
    } else if (o instanceof Float) {
      b = tu.encodeInt(Float.floatToRawIntBits((Float) o));
      flags |= SPECIAL_FLOAT;
    } else if (o instanceof Double) {
      b = tu.encodeLong(Double.doubleToRawLongBits((Double) o));
      flags |= SPECIAL_DOUBLE;
    } else if (o instanceof byte[]) {
      b = (byte[]) o;
      flags |= SPECIAL_BYTEARRAY;
    } else {
      b = serialize(o);
      flags |= SERIALIZED;
    }

    if (!isCollection && compressionCodec.isCompressionCandidate(b)) {
      byte[] compressed = compressionCodec.compress(b);
      if (compressed.length < b.length) {
        getLogger().debug(
            "Compressed %s from %d to %d",
            o.getClass().getName(), b.length, compressed.length);
        b = compressed;
        flags |= COMPRESSED;
      } else {
        getLogger().info(
            "Compression increased the size of %s from %d to %d",
            o.getClass().getName(), b.length, compressed.length);
      }
    }

    return new CachedData(flags, b, getMaxSize());
  }

  @Override
  public Object decode(CachedData d) {
    byte[] data = d.getData();
    if (data == null) {
      return null; // No data to decode
    }

    if ((d.getFlags() & COMPRESSED) != 0) {
      data = compressionCodec.decompress(data);
    }

    Object rv = null;
    int flags = d.getFlags() & SPECIAL_MASK;
    if ((d.getFlags() & SERIALIZED) != 0 && data != null) {
      rv = deserialize(data);
    } else if (flags != 0 && data != null) {
      switch (flags) {
        case SPECIAL_BOOLEAN:
          rv = tu.decodeBoolean(data);
          break;
        case SPECIAL_INT:
          rv = tu.decodeInt(data);
          break;
        case SPECIAL_LONG:
          rv = tu.decodeLong(data);
          break;
        case SPECIAL_DATE:
          rv = new Date(tu.decodeLong(data));
          break;
        case SPECIAL_BYTE:
          rv = tu.decodeByte(data);
          break;
        case SPECIAL_FLOAT:
          rv = Float.intBitsToFloat(tu.decodeInt(data));
          break;
        case SPECIAL_DOUBLE:
          rv = Double.longBitsToDouble(tu.decodeLong(data));
          break;
        case SPECIAL_BYTEARRAY:
          rv = data;
          break;
        default:
          getLogger().warn("Unable to decode: Unknown flag %x", flags);
      }
    } else {
      rv = tu.decodeString(data);
    }
    return rv;
  }

  @Override
  public int getMaxSize() {
    return maxSize;
  }

  @Override
  public boolean isForceSerializeForCollection() {
    return forceKryoSerializeForCollection;
  }

  /**
   * Set the compression threshold to the given number of bytes.  This
   * transcoder will attempt to compress any data being stored that's larger
   * than this.
   *
   * @param threshold the number of bytes
   */
  public void setCompressionThreshold(int threshold) {
    compressionCodec.setCompressionThreshold(threshold);
  }

  /**
   * Set the character set for string value transcoding (defaults to UTF-8).
   */
  public void setCharset(String to) {
    tu.setCharset(to);
  }

  /**
   * Get the character set for string value transcoding.
   */
  public String getCharset() {
    return tu.getCharset();
  }

  private byte[] serialize(Object object) {
    Kryo kryo = kryoPool.obtain();
    Output output = outputPool.obtain();

    try {
      kryo.writeClassAndObject(output, object);
      return output.toBytes();
    } catch (RuntimeException e) {
      throw new IllegalArgumentException(
          "Non-serializable object, cause=" + e.getMessage(), e);
    } finally {
      if (output.getBuffer().length <= MAX_POOLED_BUFFER_SIZE) {
        outputPool.free(output);
      }
      kryoPool.free(kryo);
    }
  }

  private Object deserialize(byte[] data) {
    Kryo kryo = kryoPool.obtain();
    try {
      return kryo.readClassAndObject(new Input(data));
    } catch (RuntimeException e) {
      getLogger().warn("Caught exception decoding %d bytes of data", data.length, e);
      return null;
    } finally {
      kryoPool.free(kryo);
    }
  }

  private Kryo createKryo() {
    Kryo kryo = new Kryo();
    if (classLoader != null) {
      kryo.setClassLoader(classLoader);
    }
    kryo.setReferences(references);
    kryo.setRegistrationRequired(false);
    kryo.setInstantiatorStrategy(new DefaultInstantiatorStrategy(new StdInstantiatorStrategy()));
    kryo.setDefaultSerializer(CompatibleFieldSerializer.class);
    kryo.addDefaultSerializer(Enum.class, EnumNameSerializer.class);

    for (Map.Entry<Integer, Class<?>> entry : registrations.entrySet()) {
      int id = entry.getKey();
      Class<?> type = entry.getValue();

      // Kryo silently overwrites an ID that is already in use.
      Registration registration = kryo.getRegistration(id);
      if (registration != null) {
        throw new IllegalArgumentException(
            "ID " + id + " is already registered for " + registration.getType().getName());
      }

      // Kryo silently ignores the new ID if the class is already registered.
      int registeredId = kryo.register(type, id).getId();
      if (registeredId != id) {
        throw new IllegalArgumentException(type.getName()
            + " is already registered by Kryo with ID " + registeredId);
      }
    }
    return kryo;
  }

  /**
   * Builder for {@link KryoSerializingTranscoder}.
   */
  public static final class Builder {
    private final Map<Integer, Class<?>> registrations = new HashMap<>();
    private boolean references;
    private ClassLoader classLoader;
    private int maxSize;
    private CompressionCodec compressionCodec = new GZIPCompressionCodec();
    private boolean isCollection;
    private boolean forceKryoSerializeForCollection;

    private Builder() {
    }

    Builder forKV() {
      this.maxSize = CachedData.MAX_SIZE;
      return this;
    }

    Builder forCollection() {
      this.maxSize = SerializingTranscoder.MAX_COLLECTION_ELEMENT_SIZE;
      this.isCollection = true;
      return this;
    }

    /**
     * Register a class with an ID. Registered classes are written as IDs instead of class names.
     * IDs 0 to 8 are reserved by Kryo.
     */
    public Builder register(Class<?> type, int id) {
      if (type == null) {
        throw new IllegalArgumentException("Class must not be null");
      }
      if (id < 0) {
        throw new IllegalArgumentException("ID must not be negative: " + id);
      }
      if (registrations.containsKey(id)) {
        throw new IllegalArgumentException(
            "ID " + id + " is already registered for " + registrations.get(id).getName());
      }
      if (registrations.containsValue(type)) {
        throw new IllegalArgumentException(type.getName() + " is already registered");
      }

      registrations.put(id, type);
      return this;
    }

    /**
     * Set whether Kryo tracks object references.
     * Enable it to serialize object graphs with cycles or shared references.
     * The default is {@code false}.
     */
    public Builder references(boolean references) {
      this.references = references;
      return this;
    }

    /**
     * Set the class loader Kryo uses to resolve class names.
     */
    public Builder classLoader(ClassLoader classLoader) {
      this.classLoader = classLoader;
      return this;
    }

    /**
     * Set the maximum stored size in bytes after any compression.
     */
    public Builder maxSize(int maxSize) {
      this.maxSize = maxSize;
      return this;
    }

    /**
     * Set the compression codec. The default is {@link GZIPCompressionCodec}.
     */
    public Builder compressionCodec(CompressionCodec codec) {
      this.compressionCodec = codec;
      return this;
    }

    /**
     * Serialize all values with Kryo, including strings and primitives.
     * Only available for collection transcoders.
     */
    public Builder forceKryoSerializationForCollection() {
      if (!isCollection) {
        throw new IllegalStateException(
            "forceKryoSerializationForCollection can only be used with collection transcoders");
      }
      this.forceKryoSerializeForCollection = true;
      return this;
    }

    /**
     * Build the transcoder.
     *
     * @throws IllegalArgumentException if a registration conflicts with Kryo
     */
    public KryoSerializingTranscoder build() {
      return new KryoSerializingTranscoder(
          registrations, classLoader, maxSize, compressionCodec,
          isCollection, forceKryoSerializeForCollection, references);
    }
  }
}
