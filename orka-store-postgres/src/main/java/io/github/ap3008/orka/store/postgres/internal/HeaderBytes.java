package io.github.ap3008.orka.store.postgres.internal;

import io.github.ap3008.orka.core.internal.RawEvent.Header;
import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import org.jspecify.annotations.Nullable;

/**
 * Turns an event's headers into the bytes of one column. Each header is its name in UTF-8 followed
 * by its value, and each of those is a 4-byte big-endian length followed by that many bytes. A null
 * value has length -1 and no bytes.
 */
final class HeaderBytes {

  private HeaderBytes() {}

  static byte[] of(List<Header> headers) {
    var out = new ByteArrayOutputStream();
    for (var header : headers) {
      write(out, header.name().getBytes(StandardCharsets.UTF_8));
      write(out, header.value());
    }
    return out.toByteArray();
  }

  private static void write(ByteArrayOutputStream out, byte @Nullable [] bytes) {
    int length = bytes == null ? -1 : bytes.length;
    out.writeBytes(ByteBuffer.allocate(Integer.BYTES).putInt(length).array());
    if (bytes != null) {
      out.writeBytes(bytes);
    }
  }
}
