package io.github.vaishakkr.orchestrator;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Assigns tasks to worker nodes, detects failures and retries on the next node.
 *
 * <p>For each task, the orchestrator picks a node (round-robin, so load spreads across the
 * cluster), starts a fresh {@link WorkerThread} and waits for it with {@code join(timeout)}.
 * <ul>
 *   <li>The thread ended and the task is done: success.</li>
 *   <li>The thread ended and the task is not done: the node crashed.</li>
 *   <li>The thread is still alive after the timeout: the node is hung. The orchestrator
 *       interrupts it and moves on.</li>
 * </ul>
 * On a crash or hang the task is retried on the next node, up to {@code maxAttempts} times.
 */
public final class Orchestrator {

    private final List<WorkerNode> nodes;
    private final FailureModel failures;
    private final Config config;
    private final EventLog log;
    private final AtomicInteger nextNode = new AtomicInteger();

    /**
     * @param maxAttempts   attempts allowed per task before it is marked FAILED
     * @param workMillis    simulated processing time of one attempt
     * @param timeoutMillis how long to wait for a node before declaring it hung
     * @param parallelism   how many tasks {@link #runAll} processes at the same time
     */
    public record Config(int maxAttempts, long workMillis, long timeoutMillis, int parallelism) {
        public Config {
            if (maxAttempts < 1) {
                throw new IllegalArgumentException("maxAttempts must be at least 1");
            }
            if (workMillis < 0 || timeoutMillis <= 0) {
                throw new IllegalArgumentException("workMillis must be >= 0 and timeoutMillis > 0");
            }
            if (parallelism < 1) {
                throw new IllegalArgumentException("parallelism must be at least 1");
            }
        }
    }

    public Orchestrator(int nodeCount, FailureModel failures, Config config, EventLog log) {
        if (nodeCount < 1) {
            throw new IllegalArgumentException("need at least one worker node");
        }
        List<WorkerNode> created = new ArrayList<>();
        for (int i = 1; i <= nodeCount; i++) {
            created.add(new WorkerNode("node-" + i));
        }
        this.nodes = Collections.unmodifiableList(created);
        this.failures = failures;
        this.config = config;
        this.log = log;
    }

    public List<WorkerNode> nodes() {
        return nodes;
    }

    /**
     * Runs one task to completion or failure on the calling thread.
     *
     * @return true if the task completed
     */
    public boolean submit(Task task) {
        return run(task, nextStartNode());
    }

    /** Round-robin choice of the first node to try, so load spreads across the cluster. */
    private int nextStartNode() {
        return Math.floorMod(nextNode.getAndIncrement(), nodes.size());
    }

    private boolean run(Task task, int start) {
        for (int attempt = 1; attempt <= config.maxAttempts(); attempt++) {
            WorkerNode node = nodes.get((start + attempt - 1) % nodes.size());
            Outcome planned = failures.decide(node.id(), task, attempt);

            task.markRunning();
            WorkerThread worker = node.newAttempt(task, planned, config.workMillis(), log);
            long began = System.nanoTime();
            worker.start();
            boolean hung = waitFor(worker, config.timeoutMillis());
            long tookMs = (System.nanoTime() - began) / 1_000_000;

            Outcome outcome = task.isDone() ? Outcome.SUCCESS : hung ? Outcome.TIMEOUT : Outcome.CRASH;
            if (outcome == Outcome.TIMEOUT) {
                log.info(node.id() + " timed out on " + task.id() + " after " + config.timeoutMillis() + " ms");
            }
            node.record(outcome);
            task.recordAttempt(new Attempt(attempt, node.id(), outcome, tookMs));

            if (outcome == Outcome.SUCCESS) {
                return true;
            }
            if (attempt < config.maxAttempts()) {
                log.info("retrying " + task.id() + " on next node...");
            }
        }
        task.markFailed();
        log.info(task.id() + " failed: all " + config.maxAttempts() + " attempts used");
        return false;
    }

    /**
     * Runs many tasks, {@code parallelism} at a time, and returns a report once all are finished.
     * The orchestrator can be reused for further batches.
     */
    public Report runAll(List<Task> tasks) {
        long began = System.nanoTime();
        ExecutorService pool = Executors.newFixedThreadPool(config.parallelism(), new NamedThreads());
        try {
            List<Future<Boolean>> results = new ArrayList<>();
            for (Task task : tasks) {
                // The start node is chosen here, in submission order, not inside the pool thread,
                // so the task-to-node mapping does not depend on thread scheduling.
                int start = nextStartNode();
                results.add(pool.submit(() -> run(task, start)));
            }
            for (Future<Boolean> result : results) {
                result.get();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while waiting for tasks", e);
        } catch (ExecutionException e) {
            throw new IllegalStateException("orchestration failed", e.getCause());
        } finally {
            pool.shutdownNow();
        }
        long elapsedMs = (System.nanoTime() - began) / 1_000_000;
        return new Report(List.copyOf(tasks), nodes, elapsedMs);
    }

    /** Waits for the worker. Returns true if it had to be cut off as hung. */
    private static boolean waitFor(WorkerThread worker, long timeoutMillis) {
        try {
            worker.join(timeoutMillis);
            if (!worker.isAlive()) {
                return false;
            }
            worker.interrupt();
            worker.join();
            return true;
        } catch (InterruptedException e) {
            worker.interrupt();
            Thread.currentThread().interrupt();
            throw new IllegalStateException("orchestrator interrupted", e);
        }
    }

    /** Names pool threads "orchestrator-1", "orchestrator-2", ... so the log is readable. */
    private static final class NamedThreads implements java.util.concurrent.ThreadFactory {
        private final AtomicInteger count = new AtomicInteger();

        @Override
        public Thread newThread(Runnable r) {
            Thread t = new Thread(r, "orchestrator-" + count.incrementAndGet());
            t.setDaemon(true);
            return t;
        }
    }
}
