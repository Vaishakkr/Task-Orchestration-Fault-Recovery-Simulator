package io.github.vaishakkr.orchestrator;

/** Lifecycle of a task inside the orchestrator. */
public enum TaskStatus {
    /** Submitted but not yet handed to any worker. */
    PENDING,
    /** A worker is currently executing it. */
    RUNNING,
    /** A worker finished it successfully. */
    COMPLETED,
    /** Every allowed attempt failed. */
    FAILED
}
