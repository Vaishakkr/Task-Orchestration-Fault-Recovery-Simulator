package io.github.vaishakkr.orchestrator;

import java.io.PrintStream;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/** A thread-safe event log. It prints each line with a timestamp and keeps a copy for inspection. */
public final class EventLog {

    private final PrintStream out;
    private final long startNanos = System.nanoTime();
    private final List<String> lines = new ArrayList<>();

    public EventLog(PrintStream out) {
        this.out = out;
    }

    /** A log that only records lines and prints nothing (used by tests). */
    public static EventLog silent() {
        return new EventLog(null);
    }

    public synchronized void info(String message) {
        lines.add(message);
        if (out != null) {
            long ms = Duration.ofNanos(System.nanoTime() - startNanos).toMillis();
            out.printf("[%6d ms] %-14s %s%n", ms, Thread.currentThread().getName(), message);
        }
    }

    public synchronized List<String> lines() {
        return Collections.unmodifiableList(new ArrayList<>(lines));
    }
}
