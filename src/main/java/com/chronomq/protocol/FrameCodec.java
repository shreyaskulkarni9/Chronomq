package com.chronomq.protocol;

import java.nio.ByteBuffer;

/**
 * Length-prefixed binary frame codec.
 *
 * Wire layout:
 *   [4B frameLength][2B apiVersion][1B opCode][8B correlationId][payload]
 *
 * frameLength = HEADER_BYTES (11) + payload.length
 */
public final class FrameCodec {
    public static final int LENGTH_PREFIX_BYTES = Integer.BYTES; // 4
    public static final int HEADER_BYTES = Short.BYTES + Byte.BYTES + Long.BYTES; // 11
    public static final int DEFAULT_MAX_FRAME_BYTES = 4 * 1024 * 1024; // 4 MiB

    private final int maxFrameBytes;

    public FrameCodec() {
        this(DEFAULT_MAX_FRAME_BYTES);
    }

    public FrameCodec(int maxFrameBytes) {
        if (maxFrameBytes <= HEADER_BYTES) {
            throw new IllegalArgumentException("maxFrameBytes must be > " + HEADER_BYTES);
        }
        this.maxFrameBytes = maxFrameBytes;
    }

    public int maxFrameBytes() {
        return maxFrameBytes;
    }

    public byte[] encode(Frame frame) {
        byte[] payload = frame.payload();
        long frameLengthLong = (long) HEADER_BYTES + payload.length;
        if (frameLengthLong > maxFrameBytes) {
            throw new ProtocolException(
                    "Frame size " + frameLengthLong + " exceeds maxFrameBytes " + maxFrameBytes
            );
        }

        int frameLength = (int) frameLengthLong;
        ByteBuffer buf = ByteBuffer.allocate(LENGTH_PREFIX_BYTES + frameLength);
        buf.putInt(frameLength);
        buf.putShort(frame.apiVersion());
        buf.put(frame.opCode().code());
        buf.putLong(frame.correlationId());
        buf.put(payload);
        return buf.array();
    }

    /**
     * Attempts to decode one complete frame from {@code buffer}.
     * If fewer than {@code LENGTH_PREFIX_BYTES + frameLength} bytes are available,
     * leaves {@code buffer.position()} unchanged and returns {@code null}.
     */
    public Frame tryDecode(ByteBuffer buffer) {
        buffer.mark();
        if (buffer.remaining() < LENGTH_PREFIX_BYTES) {
            buffer.reset();
            return null;
        }

        int frameLength = buffer.getInt();
        if (frameLength < HEADER_BYTES) {
            buffer.reset();
            throw new ProtocolException("Invalid frameLength " + frameLength + " (< " + HEADER_BYTES + ")");
        }
        if (frameLength > maxFrameBytes) {
            buffer.reset();
            throw new ProtocolException("Frame size " + frameLength + " exceeds maxFrameBytes " + maxFrameBytes);
        }

        if (buffer.remaining() < frameLength) {
            buffer.reset();
            return null;
        }

        short apiVersion = buffer.getShort();
        if (apiVersion != Frame.CURRENT_VERSION) {
            buffer.reset();
            throw new ProtocolException("Unsupported apiVersion: " + apiVersion);
        }

        OpCode opCode = OpCode.fromCode(buffer.get());
        long correlationId = buffer.getLong();

        int payloadLength = frameLength - HEADER_BYTES;
        byte[] payload = new byte[payloadLength];
        buffer.get(payload);

        return new Frame(apiVersion, opCode, correlationId, payload);
    }
}