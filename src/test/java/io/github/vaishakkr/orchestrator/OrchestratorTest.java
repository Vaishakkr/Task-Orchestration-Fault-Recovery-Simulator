package io.github.vaishakkr.orchestrator;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(30)
class OrchestratorTest {

    private static final Orchestrator.Config FAST = new Orchestrator.Config(3, 5, 500, 1);

    private static Orchestrator cluster(int nodes, FailureModel model, Orchestrator.Config config) {
        return new Orchestrator(nodes, model, config, EventLog.silent());
    }

    private static List<String> trail(Task task) {
        return task.attempts().stream().map(a -> a.nodeId() + ":" + a.outcome()).toList();
    }

    @Test
    void healthyClusterCompletesOnFirstAttempt() {
        Task task = new Task("t1", "job");
        assertTrue(cluster(3, FailureModel.never(), FAST).submit(task));
        assertEquals(TaskStatus.COMPLETED, task.status());
        assertEquals(List.of("node-1:SUCCESS"), trail(task));
    }

    @Test
    void crashedNodeIsRetriedOnTheNextNode() {
        FailureModel firstCrashes = (node, task, attempt) -> attempt == 1 ? Outcome.CRASH : Outcome.SUCCESS;
        Task task = new Task("t1", "job");
        assertTrue(cluster(3, firstCrashes, FAST).submit(task));
        assertEquals(List.of("node-1:CRASH", "node-2:SUCCESS"), trail(task));
    }

    @Test
    void hungNodeIsCutOffByTheTimeoutAndRetried() {
        FailureModel firstHangs = (node, task, attempt) -> attempt == 1 ? Outcome.TIMEOUT : Outcome.SUCCESS;
        Orchestrator.Config config = new Orchestrator.Config(3, 5, 150, 1);
        Task task = new Task("t1", "job");

        assertTrue(cluster(3, firstHangs, config).submit(task));
        assertEquals(List.of("node-1:TIMEOUT", "node-2:SUCCESS"), trail(task));
        assertTrue(task.attempts().get(0).durationMs() >= 150, "orchestrator waited for the full timeout");
    }

    @Test
    void slowWorkBeyondTheTimeoutCountsAsHung() {
        Orchestrator.Config tooSlow = new Orchestrator.Config(1, 2_000, 100, 1);
        Task task = new Task("t1", "job");
        assertFalse(cluster(1, FailureModel.never(), tooSlow).submit(task));
        assertEquals(List.of("node-1:TIMEOUT"), trail(task));
    }

    @Test
    void taskFailsAfterMaxAttempts() {
        FailureModel alwaysCrash = (node, task, attempt) -> Outcome.CRASH;
        Task task = new Task("t1", "job");
        Orchestrator orchestrator = cluster(3, alwaysCrash, FAST);

        assertFalse(orchestrator.submit(task));
        assertEquals(TaskStatus.FAILED, task.status());
        assertEquals(List.of("node-1:CRASH", "node-2:CRASH", "node-3:CRASH"), trail(task));
        orchestrator.nodes().forEach(n -> assertEquals(1, n.crashed()));
    }

    @Test
    void retriesWrapAroundWhenAttemptsExceedNodes() {
        FailureModel alwaysCrash = (node, task, attempt) -> Outcome.CRASH;
        Task task = new Task("t1", "job");
        cluster(2, alwaysCrash, new Orchestrator.Config(4, 5, 500, 1)).submit(task);
        assertEquals(List.of("node-1:CRASH", "node-2:CRASH", "node-1:CRASH", "node-2:CRASH"), trail(task));
    }

    @Test
    void sameClusterCanRunManyTasks() {
        // The first version stored Thread objects and restarted them, which throws
        // IllegalThreadStateException on the second task. Each attempt now gets a fresh thread.
        Orchestrator orchestrator = cluster(1, FailureModel.never(), FAST);
        assertDoesNotThrow(() -> {
            for (int i = 1; i <= 5; i++) {
                assertTrue(orchestrator.submit(new Task("t" + i, "job")));
            }
        });
        assertEquals(5, orchestrator.nodes().get(0).completed());
    }

    @Test
    void tasksAreSpreadRoundRobin() {
        Orchestrator orchestrator = cluster(3, FailureModel.never(), FAST);
        List<Task> tasks = new ArrayList<>();
        for (int i = 1; i <= 6; i++) {
            tasks.add(new Task("t" + i, "job"));
        }
        orchestrator.runAll(tasks);
        orchestrator.nodes().forEach(n -> assertEquals(2, n.completed(), n.id()));
    }

    @Test
    void parallelBatchAccountsForEveryAttempt() {
        Orchestrator orchestrator = cluster(4, FailureModel.random(0.3, 0.1, 42), new Orchestrator.Config(3, 5, 100, 8));
        List<Task> tasks = new ArrayList<>();
        for (int i = 1; i <= 60; i++) {
            tasks.add(new Task("t" + i, "job"));
        }
        Report report = orchestrator.runAll(tasks);

        assertEquals(60, report.completed() + report.failed(), "every task ends COMPLETED or FAILED");
        int nodeTotal = report.nodes().stream().mapToInt(n -> n.completed() + n.crashed() + n.timedOut()).sum();
        assertEquals(report.totalAttempts(), nodeTotal, "node statistics match the attempt history");
        assertEquals(report.completed(), report.nodes().stream().mapToInt(WorkerNode::completed).sum());
        assertTrue(report.recovered() > 0, "with 40% failure some tasks should recover on retry");
    }

    @Test
    void sameSeedGivesSameRunEvenInParallel() {
        assertEquals(runSeeded(2026), runSeeded(2026));
    }

    private static List<List<String>> runSeeded(long seed) {
        Orchestrator orchestrator = cluster(3, FailureModel.random(0.35, 0.15, seed), new Orchestrator.Config(3, 5, 80, 4));
        List<Task> tasks = new ArrayList<>();
        for (int i = 1; i <= 20; i++) {
            tasks.add(new Task("t" + i, "job"));
        }
        orchestrator.runAll(tasks);
        return tasks.stream().map(OrchestratorTest::trail).toList();
    }

    @Test
    void rejectsInvalidConfiguration() {
        assertThrows(IllegalArgumentException.class, () -> new Orchestrator.Config(0, 5, 100, 1));
        assertThrows(IllegalArgumentException.class, () -> new Orchestrator.Config(1, 5, 0, 1));
        assertThrows(IllegalArgumentException.class, () -> new Orchestrator.Config(1, 5, 100, 0));
        assertThrows(IllegalArgumentException.class, () -> FailureModel.random(0.7, 0.5, 1));
        assertThrows(IllegalArgumentException.class, () -> cluster(0, FailureModel.never(), FAST));
    }
}
