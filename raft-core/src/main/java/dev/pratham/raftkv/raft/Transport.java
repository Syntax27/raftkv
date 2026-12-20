package dev.pratham.raftkv.raft;

import dev.pratham.raftkv.raft.message.Envelope;

/**
 * Fire-and-forget message delivery to a peer. Implementations may drop, delay, duplicate or
 * reorder messages; Raft tolerates all of it. {@link #send} must not block.
 */
public interface Transport {

    void send(Envelope envelope);
}
