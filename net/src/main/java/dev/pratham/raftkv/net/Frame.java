package dev.pratham.raftkv.net;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;

/**
 * Unit of the wire protocol, for both clients and peers:
 *
 * <pre>length int32 | type byte | payload</pre>
 *
 * where {@code length} counts the type byte and the payload.
 */
public record Frame(byte type, byte[] payload) {

    public static final int MAX_BYTES = 1 << 20;

    public void writeTo(DataOutputStream out) throws IOException {
        out.writeInt(payload.length + 1);
        out.writeByte(type);
        out.write(payload);
    }

    public static Frame readFrom(DataInputStream in) throws IOException {
        int length = in.readInt();
        if (length < 1 || length > MAX_BYTES) {
            throw new FrameTooLargeException(length);
        }
        byte type = in.readByte();
        byte[] payload = new byte[length - 1];
        in.readFully(payload);
        return new Frame(type, payload);
    }

    public static final class FrameTooLargeException extends IOException {
        public FrameTooLargeException(int length) {
            super("frame length " + length + " outside [1, " + MAX_BYTES + "]");
        }
    }
}
