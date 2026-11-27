package io.github.vaishakkr.orchestrator;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * A unit of work the orchestrator hands to worker nodes.
 *
 * <p>A task is shared between the orchestrator thread and the worker thread that runs it,
 * so its status is {@code volatile} and its attempt history is only changed under the task's lock.
 */
public final class Task {

    private final String id;
    private final String data;
    private volatile TaskStatus status = TaskStatus.PENDING;
    private final List<Attempt> attempts = new ArrayList<>();

    public Task(String id, String data) {
        this.id = Objects.requireNonNull(id, "id");
        this.data = Objects.requireNonNull(data, "data");
    }

    public String id() {
        return id;
    }

    public String data() {
        return data;
    }

    public TaskStatus status() {
        return status;
    }

    public boolean isDone() {
        return status == TaskStatus.COMPLETED;
    }

    void markRunning() {
        status = TaskStatus.RUNNING;
    }

    void markCompleted() {
        status = TaskStatus.COMPLETED;
    }

    void markFailed() {
        status = TaskStatus.FAILED;
    }

    synchronized void recordAttempt(Attempt attempt) {
        attempts.add(attempt);
    }

    /** Every attempt made so far, oldest first. */
    public synchronized List<Attempt> attempts() {
        return Collections.unmodifiableList(new ArrayList<>(attempts));
    }

    @Override
    public String toString() {
        return "Task[id=" + id + ", data=" + data + ", status=" + status + "]";
    }
}
