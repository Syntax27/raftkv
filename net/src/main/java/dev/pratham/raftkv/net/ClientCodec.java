package dev.pratham.raftkv.net;

import dev.pratham.raftkv.kv.Command;
import dev.pratham.raftkv.kv.KvCodec;
import dev.pratham.raftkv.kv.Response;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Arrays;

/** Client protocol: request frames 0x01-0x04, response frames 0x10-0x1F. */
public final class ClientCodec {

    public static final byte PUT = 0x01;
    public static final byte GET = 0x02;
    public static final byte DELETE = 0x03;
    public static final byte SCAN = 0x04;

    private ClientCodec() {}

    public static Frame encodeRequest(Command command) {
        byte type = switch (command) {
            case Command.Put p -> PUT;
            case Command.Get g -> GET;
            case Command.Delete d -> DELETE;
            case Command.Scan s -> SCAN;
        };
        ByteArrayOutputStream bytes = new ByteArrayOutputStream(64);
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            KvCodec.writeCommandBody(out, command);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return new Frame(type, bytes.toByteArray());
    }

    public static Command decodeRequest(Frame frame) throws IOException {
        byte cmdType = switch (frame.type()) {
            case PUT -> KvCodec.CMD_PUT;
            case GET -> KvCodec.CMD_GET;
            case DELETE -> KvCodec.CMD_DELETE;
            case SCAN -> KvCodec.CMD_SCAN;
            default -> throw new IOException("unknown request type " + frame.type());
        };
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(frame.payload()));
        Command command = KvCodec.readCommandBody(in, cmdType);
        if (in.available() != 0) {
            throw new IOException("trailing bytes in request");
        }
        return command;
    }

    public static Frame encodeResponse(Response response) {
        byte[] encoded = KvCodec.encodeResponse(response);
        return new Frame(encoded[0], Arrays.copyOfRange(encoded, 1, encoded.length));
    }

    public static Response decodeResponse(Frame frame) throws IOException {
        return KvCodec.readResponseBody(new DataInputStream(new ByteArrayInputStream(frame.payload())), frame.type());
    }
}
