package dev.pratham.raftkv.harness.process;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.pratham.raftkv.client.KvClient;
import dev.pratham.raftkv.client.KvException;
import dev.pratham.raftkv.kv.Response;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Three real JVMs, real TCP, real disk: the path a user takes. */
class EndToEndTest {

    @TempDir
    Path dir;

    private static byte[] b(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    @Test
    void writesSurviveLeaderKillAndFullRestart() throws Exception {
        try (ProcessCluster cluster = new ProcessCluster(3, dir, List.of())) {
            cluster.start();
            cluster.awaitUp(Duration.ofSeconds(20));
            int leader = cluster.awaitLeader(Duration.ofSeconds(5));

            try (KvClient kv = KvClient.connect(cluster.clientAddresses())) {
                kv.put("user:42", b("pratham"));
                assertThat(kv.get("user:42")).hasValueSatisfying(v -> assertThat(v).isEqualTo(b("pratham")));
                for (int i = 0; i < 100; i++) {
                    kv.put("key-" + i, b("value-" + i));
                }
                kv.delete("key-0");
                assertThat(kv.get("key-0")).isEmpty();
                List<Response.KeyValue> range = kv.scan("key-1", "key-2", 5);
                assertThat(range).extracting(Response.KeyValue::key).containsExactly("key-1", "key-10", "key-11", "key-12", "key-13");

                cluster.kill(leader);
                kv.put("after-kill", b("yes"));
                assertThat(cluster.awaitLeader(Duration.ofSeconds(5))).isNotEqualTo(leader);
                assertThat(kv.get("key-99")).hasValueSatisfying(v -> assertThat(v).isEqualTo(b("value-99")));
                cluster.restart(leader);
            }

            // Kill everything at once and bring it back from disk.
            for (int id : cluster.ids()) {
                cluster.kill(id);
            }
            cluster.start();
            cluster.awaitUp(Duration.ofSeconds(20));
            cluster.awaitLeader(Duration.ofSeconds(5));
            try (KvClient kv = KvClient.connect(cluster.clientAddresses())) {
                assertThat(kv.get("after-kill")).hasValueSatisfying(v -> assertThat(v).isEqualTo(b("yes")));
                assertThat(kv.get("key-50")).hasValueSatisfying(v -> assertThat(v).isEqualTo(b("value-50")));
                assertThatThrownBy(() -> kv.put("k".repeat(2000), b("v"))).isInstanceOf(KvException.class).hasMessageContaining("key larger");
            }
        }
    }

    @Test
    void isolatedLeaderIsReplacedAndClientsFollow() throws Exception {
        try (ProcessCluster cluster = new ProcessCluster(3, dir, List.of("--read.mode=readindex"))) {
            cluster.start();
            cluster.awaitUp(Duration.ofSeconds(20));
            int leader = cluster.awaitLeader(Duration.ofSeconds(5));
            try (KvClient kv = KvClient.connect(cluster.clientAddresses(), Duration.ofMillis(500), Duration.ofSeconds(10))) {
                kv.put("a", b("1"));
                cluster.isolate(leader);
                kv.put("a", b("2"));
                assertThat(kv.get("a")).hasValueSatisfying(v -> assertThat(v).isEqualTo(b("2")));
                cluster.heal();
                Thread.sleep(500);
                assertThat(cluster.leader()).isPresent();
            }
        }
    }
}
