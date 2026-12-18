package com.chronomq.protocol;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import org.junit.jupiter.api.Test;

class FrameCodecTest {

    @Test
    void roundTripsFrameAndHandlesPartialReads() {
        FrameCodec codec = new FrameCodec();
        byte[] body = "hello-chronomq".getBytes(StandardCharsets.UTF_8);
        Frame original = new Frame(Frame.CURRENT_VERSION, OpCode.PRODUCE, 42L, body);

        byte[] wire = codec.encode(original);
        ByteBuffer stream = ByteBuffer.allocate(wire.length * 2);

        // Feed first 6 bytes (partial header)
        stream.put(wire, 0, 6);
        stream.flip();
        assertNull(codec.tryDecode(stream));

        // Compact, append the rest of frame 1 + all of frame 2
        stream.compact();
        stream.put(wire, 6, wire.length - 6);

        Frame second = new Frame(Frame.CURRENT_VERSION, OpCode.FETCH, 43L, new byte[0]);
        byte[] wire2 = codec.encode(second);
        stream.put(wire2);

        stream.flip();
        Frame decoded1 = codec.tryDecode(stream);
        Frame decoded2 = codec.tryDecode(stream);

        assertNotNull(decoded1);
        assertEquals(original, decoded1);
        assertNotNull(decoded2);
        assertEquals(second, decoded2);
        assertEquals(0, stream.remaining());
    }

    @Test
    void rejectsOversizedOrTruncatedLengthFrames() {
        FrameCodec codec = new FrameCodec(64);
        ByteBuffer badLen = ByteBuffer.allocate(4).putInt(4).flip();
        assertThrows(ProtocolException.class, () -> codec.tryDecode(badLen));

        ByteBuffer tooBig = ByteBuffer.allocate(4).putInt(65).flip();
        assertThrows(ProtocolException.class, () -> codec.tryDecode(tooBig));
    }
}