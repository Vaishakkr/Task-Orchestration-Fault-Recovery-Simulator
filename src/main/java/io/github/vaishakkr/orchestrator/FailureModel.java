package io.github.vaishakkr.orchestrator;

import java.util.SplittableRandom;

/**
 * Decides how a worker behaves on a given attempt. This is where failures are injected.
 *
 * <p>Separating it from the worker lets the simulator run with random failures, while tests
 * script exact failure sequences.
 */
@FunctionalInterface
public interface FailureModel {

    /**
     * @param nodeId        the worker node about to run the task
     * @param task          the task being run
     * @param attemptNumber 1-based attempt number for this task
     * @return the behaviour to simulate on this attempt
     */
    Outcome decide(String nodeId, Task task, int attemptNumber);

    /** A model where every attempt succeeds. */
    static FailureModel never() {
        return (nodeId, task, attempt) -> Outcome.SUCCESS;
    }

    /**
     * A random model: each attempt crashes with probability {@code crashRate}, otherwise hangs with
     * probability {@code hangRate}, otherwise succeeds.
     *
     * <p>Each roll is derived from (seed, task id, attempt number) rather than drawn from one shared
     * generator, so a given seed reproduces the same failures even when tasks run in parallel and
     * threads are scheduled in a different order.
     */
    static FailureModel random(double crashRate, double hangRate, long seed) {
        if (crashRate < 0 || hangRate < 0 || crashRate + hangRate > 1) {
            throw new IllegalArgumentException("rates must be >= 0 and sum to at most 1");
        }
        return (nodeId, task, attempt) -> {
            long key = seed * 0x9E3779B97F4A7C15L + task.id().hashCode() * 1_000_003L + attempt;
            double roll = new SplittableRandom(key).nextDouble();
            if (roll < crashRate) {
                return Outcome.CRASH;
            }
            if (roll < crashRate + hangRate) {
                return Outcome.TIMEOUT;
            }
            return Outcome.SUCCESS;
        };
    }
}
