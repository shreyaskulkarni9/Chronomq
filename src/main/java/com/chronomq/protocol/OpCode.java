package com.chronomq.protocol;

public enum OpCode {
    PRODUCE((byte) 1),
    FETCH((byte) 2),
    CREATE_TOPIC((byte) 3),
    ERROR((byte) 127);

    private final byte code;

    OpCode(byte code) {
        this.code = code;
    }

    public byte code() {
        return code;
    }

    public static OpCode fromCode(byte code) {
        for (OpCode op : values()) {
            if (op.code == code) {
                return op;
            }
        }
        throw new ProtocolException("Unknown opcode: " + Byte.toUnsignedInt(code));
    }
}