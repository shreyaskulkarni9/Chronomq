package com.chronomq.storage;

import java.util.Arrays;
import java.util.Objects;

public record LogRecord(
        long offset,
        long timestampMs,
        byte[] key,
        byte[] value
) {
    public LogRecord {
        Objects.requireNonNull(value, "value must not be null");
        key = key == null ? null : Arrays.copyOf(key, key.length);
        value = Arrays.copyOf(value, value.length);
    }

    @Override
    public byte[] key() {
        return key == null ? null : Arrays.copyOf(key, key.length);
    }

    @Override
    public byte[] value() {
        return Arrays.copyOf(value, value.length);
    }
}