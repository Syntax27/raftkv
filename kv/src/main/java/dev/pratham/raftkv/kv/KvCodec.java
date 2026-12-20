package dev.pratham.raftkv.kv;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInput;
import java.io.DataInputStream;
import java.io.DataOutput;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/**
 * Binary encoding of commands (as stored in the log) and responses (as cached in the de-dup table
 * and sent to clients). Strings are {@code int32 length + UTF-8}; byte values are
 * {@code int32 length + bytes}, with length -1 meaning absent.
 */
public final class KvCodec {

    // Log command types (cmdType). 0 is reserved for Raft's no-op.
    public static final byte CMD_PUT = 1;
    public static final byte CMD_DELETE = 2;
    public static final byte CMD_GET = 3;
    public static final byte CMD_SCAN = 4;

    // Response types, shared with the client protocol.
    public static final byte OK = 0x10;
    public static final byte NOT_FOUND = 0x11;
    public static final byte NOT_LEADER = 0x12;
    public static final byte TIMEOUT = 0x13;
    public static final byte RANGE = 0x14;
    public static final byte ERROR = 0x1F;

    /** Upper bound on any single length field, so a corrupt length cannot allocate gigabytes. */
    private static final int MAX_FIELD_BYTES = 1 << 20;

    private KvCodec() {}

    // ---------------------------------------------------------------- commands

    public static byte cmdType(Command c) {
        return switch (c) {
            case Command.Put p -> CMD_PUT;
            case Command.Delete d -> CMD_DELETE;
            case Command.Get g -> CMD_GET;
            case Command.Scan s -> CMD_SCAN;
        };
    }

    public static byte[] encodeCommand(Command c) {
        return encode(out -> {
            out.writeByte(cmdType(c));
            writeCommandBody(out, c);
        });
    }

    public static Command decodeCommand(byte[] bytes) {
        try {
            DataInputStream in = new DataInputStream(new ByteArrayInputStream(bytes));
            return readCommandBody(in, in.readByte());
        } catch (IOException e) {
            throw new UncheckedIOException("corrupt command", e);
        }
    }

    public static void writeCommandBody(DataOutput out, Command c) throws IOException {
        out.writeLong(c.clientId());
        out.writeLong(c.seq());
        switch (c) {
            case Command.Put p -> {
                writeString(out, p.key());
                writeBytes(out, p.value());
            }
            case Command.Delete d -> writeString(out, d.key());
            case Command.Get g -> writeString(out, g.key());
            case Command.Scan s -> {
                writeString(out, s.startKey());
                writeString(out, s.endKey());
                out.writeInt(s.limit());
            }
        }
    }

    public static Command readCommandBody(DataInput in, byte cmdType) throws IOException {
        long clientId = in.readLong();
        long seq = in.readLong();
        return switch (cmdType) {
            case CMD_PUT -> new Command.Put(clientId, seq, readString(in), readBytes(in));
            case CMD_DELETE -> new Command.Delete(clientId, seq, readString(in));
            case CMD_GET -> new Command.Get(clientId, seq, readString(in));
            case CMD_SCAN -> new Command.Scan(clientId, seq, readString(in), readString(in), in.readInt());
            default -> throw new IOException("unknown command type " + cmdType);
        };
    }

    // ---------------------------------------------------------------- responses

    public static byte responseType(Response r) {
        return switch (r) {
            case Response.Ok ok -> OK;
            case Response.NotFound nf -> NOT_FOUND;
            case Response.NotLeader nl -> NOT_LEADER;
            case Response.Timeout t -> TIMEOUT;
            case Response.Range range -> RANGE;
            case Response.Error e -> ERROR;
        };
    }

    /** Type byte followed by the body. */
    public static byte[] encodeResponse(Response r) {
        return encode(out -> {
            out.writeByte(responseType(r));
            writeResponseBody(out, r);
        });
    }

    public static Response decodeResponse(byte[] bytes) {
        try {
            DataInputStream in = new DataInputStream(new ByteArrayInputStream(bytes));
            return readResponseBody(in, in.readByte());
        } catch (IOException e) {
            throw new UncheckedIOException("corrupt response", e);
        }
    }

    public static void writeResponseBody(DataOutput out, Response r) throws IOException {
        switch (r) {
            case Response.Ok ok -> writeBytes(out, ok.value());
            case Response.NotFound nf -> {}
            case Response.NotLeader nl -> out.writeInt(nl.leaderHint());
            case Response.Timeout t -> {}
            case Response.Range range -> {
                out.writeInt(range.entries().size());
                for (Response.KeyValue kv : range.entries()) {
                    writeString(out, kv.key());
                    writeBytes(out, kv.value());
                }
            }
            case Response.Error e -> writeString(out, e.message());
        }
    }

    public static Response readResponseBody(DataInput in, byte type) throws IOException {
        return switch (type) {
            case OK -> new Response.Ok(readBytes(in));
            case NOT_FOUND -> new Response.NotFound();
            case NOT_LEADER -> new Response.NotLeader(in.readInt());
            case TIMEOUT -> new Response.Timeout();
            case RANGE -> {
                int n = in.readInt();
                if (n < 0 || n > MAX_FIELD_BYTES) {
                    throw new IOException("bad range size " + n);
                }
                List<Response.KeyValue> entries = new ArrayList<>(n);
                for (int i = 0; i < n; i++) {
                    entries.add(new Response.KeyValue(readString(in), readBytes(in)));
                }
                yield new Response.Range(entries);
            }
            case ERROR -> new Response.Error(readString(in));
            default -> throw new IOException("unknown response type " + type);
        };
    }

    // ---------------------------------------------------------------- primitives

    public static void writeString(DataOutput out, String s) throws IOException {
        byte[] b = s.getBytes(StandardCharsets.UTF_8);
        out.writeInt(b.length);
        out.write(b);
    }

    public static String readString(DataInput in) throws IOException {
        byte[] b = readBytes(in);
        if (b == null) {
            throw new IOException("null string");
        }
        return new String(b, StandardCharsets.UTF_8);
    }

    public static void writeBytes(DataOutput out, byte[] b) throws IOException {
        if (b == null) {
            out.writeInt(-1);
            return;
        }
        out.writeInt(b.length);
        out.write(b);
    }

    public static byte[] readBytes(DataInput in) throws IOException {
        int n = in.readInt();
        if (n == -1) {
            return null;
        }
        if (n < 0 || n > MAX_FIELD_BYTES) {
            throw new IOException("bad length " + n);
        }
        byte[] b = new byte[n];
        try {
            in.readFully(b);
        } catch (EOFException e) {
            throw new IOException("truncated field of " + n + " bytes", e);
        }
        return b;
    }

    @FunctionalInterface
    interface Writer {
        void write(DataOutputStream out) throws IOException;
    }

    static byte[] encode(Writer writer) {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream(64);
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            writer.write(out);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return bytes.toByteArray();
    }
}
