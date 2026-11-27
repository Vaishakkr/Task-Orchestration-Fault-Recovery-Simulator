package io.github.vaishakkr.orchestrator;

/**
 * The thread that runs one attempt of one task on one worker node.
 *
 * <p>{@link #run()} simulates processing with {@code sleep}, then either completes the task,
 * throws (a crash) or blocks until the orchestrator interrupts it (a hang).
 */
final class WorkerThread extends Thread {

    private final WorkerNode node;
    private final Task task;
    private final Outcome planned;
    private final long workMillis;
    private final EventLog log;
    private volatile boolean crashed;

    WorkerThread(WorkerNode node, Task task, Outcome planned, long workMillis, EventLog log) {
        super(node.id() + "/" + task.id());
        this.node = node;
        this.task = task;
        this.planned = planned;
        this.workMillis = workMillis;
        this.log = log;
        setDaemon(true);
    }

    @Override
    public void run() {
        log.info(node.id() + " started " + task.id());
        try {
            Thread.sleep(workMillis);
            switch (planned) {
                case CRASH -> throw new IllegalStateException("simulated crash on " + node.id());
                case TIMEOUT -> {
                    // Simulates a node that stops responding: it never finishes on its own.
                    while (true) {
                        Thread.sleep(Long.MAX_VALUE);
                    }
                }
                case SUCCESS -> {
                    task.markCompleted();
                    log.info(node.id() + " finished " + task.id());
                }
            }
        } catch (InterruptedException e) {
            // The orchestrator gave up on this node. Exit quietly without touching the task.
            Thread.currentThread().interrupt();
        } catch (RuntimeException e) {
            crashed = true;
            log.info(node.id() + " crashed: " + e.getMessage());
        }
    }

    boolean crashed() {
        return crashed;
    }
}
