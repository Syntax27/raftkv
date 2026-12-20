package dev.pratham.raftkv.raft.storage;

/** Durable storage for {@link PersistentState}. {@link #save} returns only once the write is durable. */
public interface MetaStore extends AutoCloseable {

    PersistentState load();

    void save(PersistentState state);

    @Override
    default void close() {}
}
