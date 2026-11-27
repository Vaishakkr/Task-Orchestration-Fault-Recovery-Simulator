package io.github.vaishakkr.orchestrator;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * A worker node in the cluster. It keeps per-node statistics that survive across tasks.
 *
 * <p>A Java {@link Thread} can only be started once, so the node does not extend {@code Thread}
 * itself. Instead, every attempt gets a fresh {@link WorkerThread}. This lets the same node run
 * any number of tasks.
 */
public final class WorkerNode {

    private final String id;
    private final AtomicInteger completed = new AtomicInteger();
    private final AtomicInteger crashed = new AtomicInteger();
    private final AtomicInteger timedOut = new AtomicInteger();

    public WorkerNode(String id) {
        this.id = id;
    }

    public String id() {
        return id;
    }

    /** Creates a new, not-yet-started thread that runs {@code task} on this node. */
    WorkerThread newAttempt(Task task, Outcome planned, long workMillis, EventLog log) {
        return new WorkerThread(this, task, planned, workMillis, log);
    }

    void record(Outcome outcome) {
        switch (outcome) {
            case SUCCESS -> completed.incrementAndGet();
            case CRASH -> crashed.incrementAndGet();
            case TIMEOUT -> timedOut.incrementAndGet();
        }
    }

    public int completed() {
        return completed.get();
    }

    public int crashed() {
        return crashed.get();
    }

    public int timedOut() {
        return timedOut.get();
    }

    @Override
    public String toString() {
        return id;
    }
}
