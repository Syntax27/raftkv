package dev.pratham.raftkv.storage;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

final class Directories {

    private Directories() {}

    /**
     * Makes creates, renames and deletes inside {@code dir} durable. Needed on Linux after a rename
     * or a new segment file. Windows does not allow opening a directory this way, and NTFS
     * journals the metadata anyway, so failure there is ignored.
     */
    static void fsync(Path dir) {
        try (FileChannel channel = FileChannel.open(dir, StandardOpenOption.READ)) {
            channel.force(true);
        } catch (IOException ignored) {
            // Not supported on this platform.
        }
    }
}
