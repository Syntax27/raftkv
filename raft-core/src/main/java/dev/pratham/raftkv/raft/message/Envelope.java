package dev.pratham.raftkv.raft.message;

/**
 * A message in flight. {@code rpcId} is echoed by replies. The leader uses it as a heartbeat round
 * number: a reply carrying round {@code r} proves the follower still accepted this leader after
 * round {@code r} started, which is what ReadIndex needs.
 */
public record Envelope(int from, int to, long rpcId, RaftMessage message) {}
