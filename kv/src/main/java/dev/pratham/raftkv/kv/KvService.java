package dev.pratham.raftkv.kv;

import dev.pratham.raftkv.raft.Outcome;
import dev.pratham.raftkv.raft.RaftNode;
import java.nio.charset.StandardCharsets;
import java.util.function.Consumer;

/**
 * Turns client commands into Raft proposals or reads. Must be called on the node's event loop
 * thread; replies are delivered on that thread too.
 */
public final class KvService {

    public static final int MAX_KEY_BYTES = 1024;
    public static final int MAX_VALUE_BYTES = 64 * 1024;
    public static final int MAX_SCAN_LIMIT = 10_000;

    public enum ReadMode {
        /** Reads go through the log like writes. One replication round trip, obviously correct. */
        LOG,
        /** Reads confirm leadership with a heartbeat round, then read locally. No disk write. */
        READ_INDEX
    }

    private final RaftNode node;
    private final KvStateMachine stateMachine;
    private final ReadMode readMode;

    public KvService(RaftNode node, KvStateMachine stateMachine, ReadMode readMode) {
        this.node = node;
        this.stateMachine = stateMachine;
        this.readMode = readMode;
    }

    public void submit(Command command, Consumer<Response> reply) {
        String invalid = validate(command);
        if (invalid != null) {
            reply.accept(new Response.Error(invalid));
            return;
        }
        Consumer<Outcome> done = outcome -> reply.accept(toResponse(outcome));
        if (command.isRead() && readMode == ReadMode.READ_INDEX) {
            node.read(() -> stateMachine.query(command), done);
        } else {
            node.propose(KvCodec.encodeCommand(command), done);
        }
    }

    private static Response toResponse(Outcome outcome) {
        return switch (outcome) {
            case Outcome.Committed c -> KvCodec.decodeResponse(c.result());
            case Outcome.NotLeader n -> new Response.NotLeader(n.leaderHint());
            case Outcome.Unknown u -> new Response.Timeout();
        };
    }

    static String validate(Command command) {
        return switch (command) {
            case Command.Put p -> p.value() == null ? "value is required"
                    : p.value().length > MAX_VALUE_BYTES ? "value larger than " + MAX_VALUE_BYTES + " bytes"
                    : checkKey(p.key());
            case Command.Delete d -> checkKey(d.key());
            case Command.Get g -> checkKey(g.key());
            case Command.Scan s -> s.limit() < 1 || s.limit() > MAX_SCAN_LIMIT
                    ? "scan limit must be in [1, " + MAX_SCAN_LIMIT + "]"
                    : !s.endKey().isEmpty() && s.startKey().compareTo(s.endKey()) > 0
                    ? "scan start key is after end key"
                    : null;
        };
    }

    private static String checkKey(String key) {
        if (key.isEmpty()) {
            return "empty key";
        }
        if (key.getBytes(StandardCharsets.UTF_8).length > MAX_KEY_BYTES) {
            return "key larger than " + MAX_KEY_BYTES + " bytes";
        }
        return null;
    }
}
