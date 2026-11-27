package io.github.vaishakkr.orchestrator;

/**
 * One try of a task on one worker node.
 *
 * @param attemptNumber 1-based attempt counter for the task
 * @param nodeId        the worker node that ran this attempt
 * @param outcome       how the attempt ended
 * @param durationMs    wall-clock time the orchestrator waited for the attempt
 */
public record Attempt(int attemptNumber, String nodeId, Outcome outcome, long durationMs) {
}
