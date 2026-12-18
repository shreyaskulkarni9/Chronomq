package com.chronomq.protocol;

import java.util.Arrays;
import java.util.Objects;

public record Frame(short apiVersion, OpCode opCode, long correlationId, byte[] payload) {
    public static final short CURRENT_VERSION = 1;

    public Frame {
        Objects.requireNonNull(opCode, "opCode must not be null");
        Objects.requireNonNull(payload, "payload must not be null");
        payload = Arrays.copyOf(payload, payload.length);
    }

    @Override
    public byte[] payload() {
        return Arrays.copyOf(payload, payload.length);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof Frame other)) {
            return false;
        }
        return apiVersion == other.apiVersion
                && correlationId == other.correlationId
                && opCode == other.opCode
                && Arrays.equals(payload, other.payload);
    }

    @Override
    public int hashCode() {
        int result = Objects.hash(apiVersion, opCode, correlationId);
        result = 31 * result + Arrays.hashCode(payload);
        return result;
    }
}