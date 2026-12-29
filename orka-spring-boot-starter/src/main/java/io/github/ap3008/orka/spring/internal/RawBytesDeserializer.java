package io.github.ap3008.orka.spring.internal;

import static java.util.Objects.requireNonNull;

import java.nio.ByteBuffer;
import java.util.Map;
import org.apache.commons.logging.LogFactory;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.utils.Utils;
import org.jspecify.annotations.Nullable;
import org.springframework.core.log.LogAccessor;
import org.springframework.kafka.support.KafkaUtils;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.kafka.support.serializer.SerializationUtils;

/**
 * Calls the application's deserializer and attaches a {@link RawPartsHeader} to the headers. It
 * never throws: an error is kept in the raw parts and the result is null. Public only because Kafka
 * creates it by reflection.
 */
public final class RawBytesDeserializer<T> implements Deserializer<@Nullable T> {

  /** Prefix of the property that holds the application's own deserializer class. */
  static final String ORIGINAL_PREFIX = "orka.original.";

  private static final LogAccessor LOG =
      new LogAccessor(LogFactory.getLog(RawBytesDeserializer.class));

  private @Nullable Deserializer<T> original;
  private boolean isKey;

  /** Used by Kafka, which then calls {@link #configure}. */
  public RawBytesDeserializer() {}

  RawBytesDeserializer(Deserializer<T> original, boolean isKey) {
    this.original = original;
    this.isKey = isKey;
  }

  @Override
  @SuppressWarnings("unchecked")
  public void configure(Map<String, ?> configs, boolean isKey) {
    this.isKey = isKey;
    if (original == null) {
      var name =
          ORIGINAL_PREFIX
              + (isKey
                  ? ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG
                  : ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG);
      var type = ConfigDef.parseType(name, configs.get(name), ConfigDef.Type.CLASS);
      original = (Deserializer<T>) Utils.newInstance((Class<?>) type);
    }
    original.configure(configs, isKey);
  }

  /** The variant that Kafka calls. Kafka never passes null bytes. */
  @Override
  public @Nullable T deserialize(String topic, Headers headers, ByteBuffer data) {
    var parts = RawPartsHeader.takeOrStart(headers);
    var raw = data.duplicate();
    var errorHeader =
        isKey
            ? KafkaUtils.KEY_DESERIALIZER_EXCEPTION_HEADER
            : KafkaUtils.VALUE_DESERIALIZER_EXCEPTION_HEADER;
    var sentHeader = headers.lastHeader(errorHeader);
    T result = null;
    DeserializationException error = null;
    try {
      result = requireNonNull(original).deserialize(topic, headers, data);
      var reported = headers.lastHeader(errorHeader);
      if (result instanceof DeserializationException returned) {
        error = returned;
      } else if (result == null && reported != null && !reported.equals(sentHeader)) {
        error = reportedError(reported, raw);
        headers.remove(errorHeader);
      }
    } catch (Exception e) {
      error = failure(raw, e);
    }
    var part = new RawPartsHeader.Part(raw, error);
    if (isKey) {
      parts.rawKey = part;
    } else {
      parts.rawValue = part;
    }
    headers.add(parts);
    return error == null ? result : null;
  }

  @Override
  public @Nullable T deserialize(String topic, byte[] data) {
    return requireNonNull(original).deserialize(topic, data);
  }

  @Override
  public void close() {
    if (original != null) {
      original.close();
    }
  }

  /** Reads the error that {@code ErrorHandlingDeserializer} serialized into its header. */
  private DeserializationException reportedError(Header header, ByteBuffer raw) {
    var error = SerializationUtils.byteArrayToDeserializationException(LOG, header);
    return error != null ? error : failure(raw, null);
  }

  private DeserializationException failure(ByteBuffer raw, @Nullable Exception cause) {
    return new DeserializationException("failed to deserialize", Utils.toArray(raw), isKey, cause);
  }
}
