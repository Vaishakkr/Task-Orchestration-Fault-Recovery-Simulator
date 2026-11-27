package io.github.vaishakkr.orchestrator;

import java.util.List;

/** The result of a batch run: every task with its attempt history, plus per-node statistics. */
public record Report(List<Task> tasks, List<WorkerNode> nodes, long elapsedMs) {

    public long completed() {
        return tasks.stream().filter(Task::isDone).count();
    }

    public long failed() {
        return tasks.stream().filter(t -> t.status() == TaskStatus.FAILED).count();
    }

    /** Tasks that completed, but only after at least one failed attempt. */
    public long recovered() {
        return tasks.stream().filter(t -> t.isDone() && t.attempts().size() > 1).count();
    }

    public int totalAttempts() {
        return tasks.stream().mapToInt(t -> t.attempts().size()).sum();
    }

    /** A plain-text summary table for the console. */
    public String render() {
        StringBuilder sb = new StringBuilder();
        sb.append(System.lineSeparator()).append("=== Run summary ===").append(System.lineSeparator());
        sb.append(String.format("Tasks: %d   completed: %d   recovered after failure: %d   failed: %d%n",
                tasks.size(), completed(), recovered(), failed()));
        sb.append(String.format("Attempts: %d   elapsed: %d ms%n%n", totalAttempts(), elapsedMs));

        sb.append(String.format("%-8s %-10s %s%n", "Task", "Status", "Attempts (node: outcome)"));
        for (Task task : tasks) {
            StringBuilder trail = new StringBuilder();
            for (Attempt a : task.attempts()) {
                if (!trail.isEmpty()) {
                    trail.append(" -> ");
                }
                trail.append(a.nodeId()).append(": ").append(a.outcome());
            }
            sb.append(String.format("%-8s %-10s %s%n", task.id(), task.status(), trail));
        }

        sb.append(System.lineSeparator());
        sb.append(String.format("%-8s %9s %7s %9s%n", "Node", "Completed", "Crashed", "Timed out"));
        for (WorkerNode node : nodes) {
            sb.append(String.format("%-8s %9d %7d %9d%n", node.id(), node.completed(), node.crashed(), node.timedOut()));
        }
        return sb.toString();
    }
}
