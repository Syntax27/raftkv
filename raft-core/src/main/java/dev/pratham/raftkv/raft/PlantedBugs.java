package dev.pratham.raftkv.raft;

/**
 * Switches that deliberately break the algorithm. They exist so the fault-injection harness can
 * prove it notices each kind of bug. Never enable outside tests.
 *
 * @param commitPriorTermByCounting commit an entry from an earlier term once it is on a majority,
 *     ignoring the Figure 8 rule
 * @param skipVotePersistence persist the term but not {@code votedFor}, so a restarted node can
 *     vote twice in one term
 * @param ackBeforeFsync acknowledge appends (and count the leader's own copy) before the log is
 *     fsynced; the log is only synced once a second
 */
public record PlantedBugs(
        boolean commitPriorTermByCounting, boolean skipVotePersistence, boolean ackBeforeFsync) {

    public static final PlantedBugs NONE = new PlantedBugs(false, false, false);

    public boolean any() {
        return commitPriorTermByCounting || skipVotePersistence || ackBeforeFsync;
    }
}
