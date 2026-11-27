package io.github.vaishakkr.orchestrator;

/** What happened when one worker node tried to run one task. */
public enum Outcome {
    /** The worker finished the task. */
    SUCCESS,
    /** The worker threw an exception while processing (a simulated crash). */
    CRASH,
    /** The worker stopped responding and was cut off by the orchestrator's timeout. */
    TIMEOUT
}
