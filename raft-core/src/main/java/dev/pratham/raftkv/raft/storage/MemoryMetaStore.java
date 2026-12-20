package dev.pratham.raftkv.raft.storage;

/** In-memory {@link MetaStore}. Survives a simulated crash because the object outlives the node. */
public final class MemoryMetaStore implements MetaStore {

    private PersistentState state = PersistentState.INITIAL;

    @Override
    public PersistentState load() {
        return state;
    }

    @Override
    public void save(PersistentState state) {
        this.state = state;
    }
}
