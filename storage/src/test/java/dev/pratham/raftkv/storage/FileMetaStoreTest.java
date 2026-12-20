package dev.pratham.raftkv.storage;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.pratham.raftkv.raft.storage.PersistentState;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class FileMetaStoreTest {

    @TempDir
    Path dir;

    @Test
    void startsEmpty() {
        assertThat(new FileMetaStore(dir).load()).isEqualTo(PersistentState.INITIAL);
    }

    @Test
    void savedStateSurvivesReopen() {
        new FileMetaStore(dir).save(new PersistentState(7, 3));
        new FileMetaStore(dir).save(new PersistentState(8, -1));

        assertThat(new FileMetaStore(dir).load()).isEqualTo(new PersistentState(8, -1));
    }

    @Test
    void crashBeforeRenameKeepsOldValue() throws IOException {
        FileMetaStore store = new FileMetaStore(dir);
        store.save(new PersistentState(4, 2));
        // A crash after writing the temp file but before the rename leaves this behind.
        Files.write(dir.resolve("meta.bin.tmp"), new byte[] {1, 2, 3});

        assertThat(new FileMetaStore(dir).load()).isEqualTo(new PersistentState(4, 2));
        store.save(new PersistentState(5, 1));
        assertThat(new FileMetaStore(dir).load()).isEqualTo(new PersistentState(5, 1));
    }

    @Test
    void corruptionIsRefused() throws IOException {
        new FileMetaStore(dir).save(new PersistentState(9, 1));
        Path file = dir.resolve("meta.bin");
        byte[] bytes = Files.readAllBytes(file);
        bytes[10] ^= 0x01;
        Files.write(file, bytes);

        assertThatThrownBy(() -> new FileMetaStore(dir).load()).hasMessageContaining("corrupt");
    }
}
