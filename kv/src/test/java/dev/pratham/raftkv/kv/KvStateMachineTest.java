package dev.pratham.raftkv.kv;

import static org.assertj.core.api.Assertions.assertThat;

import dev.pratham.raftkv.raft.LogEntry;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

class KvStateMachineTest {

    private final KvStateMachine sm = new KvStateMachine();
    private long index;

    private Response apply(Command c) {
        return KvCodec.decodeResponse(sm.apply(new LogEntry(1, ++index, KvCodec.encodeCommand(c))));
    }

    private static byte[] b(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    @Test
    void putGetDelete() {
        assertThat(apply(new Command.Get(1, 1, "k"))).isInstanceOf(Response.NotFound.class);
        assertThat(apply(new Command.Put(1, 2, "k", b("v1")))).isInstanceOf(Response.Ok.class);
        assertThat(((Response.Ok) apply(new Command.Get(1, 3, "k"))).value()).isEqualTo(b("v1"));
        apply(new Command.Delete(1, 4, "k"));
        assertThat(apply(new Command.Get(1, 5, "k"))).isInstanceOf(Response.NotFound.class);
    }

    @Test
    void retriedCommandIsAppliedOnce() {
        apply(new Command.Put(1, 1, "k", b("first")));
        apply(new Command.Put(2, 1, "k", b("second")));

        // Client 1 never saw its ack and resends seq 1. It must not overwrite client 2's value.
        Response retry = apply(new Command.Put(1, 1, "k", b("first")));

        assertThat(retry).isInstanceOf(Response.Ok.class);
        assertThat(sm.get("k")).hasValue(b("second"));
    }

    @Test
    void retriedReadReturnsCachedResult() {
        apply(new Command.Put(1, 1, "k", b("old")));
        Response first = apply(new Command.Get(2, 1, "k"));
        apply(new Command.Put(1, 2, "k", b("new")));

        Response retry = apply(new Command.Get(2, 1, "k"));

        assertThat(((Response.Ok) retry).value()).isEqualTo(((Response.Ok) first).value()).isEqualTo(b("old"));
    }

    @Test
    void scanReturnsSortedRange() {
        for (String k : new String[] {"b", "d", "a", "c", "e"}) {
            apply(new Command.Put(1, ++index, k, b(k.toUpperCase())));
        }

        Response.Range range = (Response.Range) apply(new Command.Scan(2, 1, "b", "e", 10));
        assertThat(range.entries()).extracting(Response.KeyValue::key).containsExactly("b", "c", "d");

        Response.Range limited = (Response.Range) KvCodec.decodeResponse(sm.query(new Command.Scan(2, 2, "a", "", 2)));
        assertThat(limited.entries()).extracting(Response.KeyValue::key).containsExactly("a", "b");
    }

    @Test
    void validationRejectsOversizedInput() {
        assertThat(KvService.validate(new Command.Put(1, 1, "k".repeat(1025), b("v")))).contains("key");
        assertThat(KvService.validate(new Command.Put(1, 1, "k", new byte[64 * 1024 + 1]))).contains("value");
        assertThat(KvService.validate(new Command.Scan(1, 1, "z", "a", 5))).contains("after");
        assertThat(KvService.validate(new Command.Put(1, 1, "k", b("v")))).isNull();
    }
}
