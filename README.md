# Task Orchestration & Fault Recovery Simulator

[![CI](https://github.com/Vaishakkr/Task-Orchestration-Fault-Recovery-Simulator/actions/workflows/ci.yml/badge.svg)](https://github.com/Vaishakkr/Task-Orchestration-Fault-Recovery-Simulator/actions/workflows/ci.yml)
![Java 21](https://img.shields.io/badge/Java-21-orange)
![License](https://img.shields.io/badge/license-Apache--2.0-blue)

A Java simulation of how a distributed scheduler keeps work running when machines fail.

An **orchestrator** hands tasks to a cluster of **worker nodes**. Each node runs its attempt on its own thread. Nodes can **crash** (throw mid-task) or **hang** (stop responding). The orchestrator detects both, and **retries the task on the next node** until it completes or runs out of attempts. At the end it prints a per-task and per-node report.

It uses only the Java standard library: `Thread`, `join(timeout)`, `interrupt()`, `ExecutorService`, atomics and `volatile`.

## Sample run

```text
$ java -jar build/libs/task-orchestration-fault-recovery-simulator-1.0.0.jar --seed 7 --tasks 6 --work 200 --timeout 600
Cluster: 3 nodes | tasks: 6 | crash 30% | hang 10% | max attempts 3 | seed 7

[    65 ms] node-2/t2      node-2 started t2
[    66 ms] node-1/t1      node-1 started t1
[   267 ms] node-1/t1      node-1 finished t1
[   268 ms] node-2/t2      node-2 crashed: simulated crash on node-2
[   272 ms] orchestrator-2 retrying t2 on next node...
[   273 ms] node-3/t2      node-3 started t2
  ...
[   878 ms] node-3/t6      node-3 crashed: simulated crash on node-3
[   879 ms] orchestrator-1 retrying t6 on next node...
[   880 ms] node-1/t6      node-1 started t6
[  1081 ms] node-1/t6      node-1 crashed: simulated crash on node-1
[  1082 ms] orchestrator-1 retrying t6 on next node...
[  1083 ms] node-2/t6      node-2 started t6
[  1284 ms] node-2/t6      node-2 finished t6

=== Run summary ===
Tasks: 6   completed: 6   recovered after failure: 2   failed: 0
Attempts: 9   elapsed: 1240 ms

Task     Status     Attempts (node: outcome)
t1       COMPLETED  node-1: SUCCESS
t2       COMPLETED  node-2: CRASH -> node-3: SUCCESS
t3       COMPLETED  node-3: SUCCESS
t4       COMPLETED  node-1: SUCCESS
t5       COMPLETED  node-2: SUCCESS
t6       COMPLETED  node-3: CRASH -> node-1: CRASH -> node-2: SUCCESS

Node     Completed Crashed Timed out
node-1           2       1         0
node-2           2       1         0
node-3           2       1         0
```

The same seed always gives the same task outcomes, even though tasks run in parallel.

## How it works

```mermaid
flowchart TD
    M[Main] -->|creates tasks| O[Orchestrator]
    O -->|round-robin| N1[node-1]
    O --> N2[node-2]
    O --> N3[node-3]
    N1 -->|fresh WorkerThread per attempt| W[run: sleep, then succeed / crash / hang]
    W --> J{"join(timeout)"}
    J -->|ended, task done| S[SUCCESS]
    J -->|ended, task not done| C[CRASH]
    J -->|still alive| T["TIMEOUT: interrupt()"]
    C --> R{attempts left?}
    T --> R
    R -->|yes| NEXT[retry on next node]
    R -->|no| F[FAILED]
    NEXT --> J
```

1. `Main` builds a cluster of N `WorkerNode`s and a batch of `Task`s.
2. `Orchestrator.runAll` processes tasks `--parallel` at a time on a thread pool. Each task gets a starting node in round-robin order, so load spreads across the cluster.
3. For every attempt, the node creates a **fresh** `WorkerThread`, because a Java thread can only be started once. The orchestrator `start()`s it and waits with `join(timeout)`.
4. The orchestrator classifies the result:
   - The thread ended and the task is done: **SUCCESS**.
   - The thread ended and the task is not done: the node **crashed**.
   - The thread is still alive after the timeout: the node is **hung**. The orchestrator interrupts it and moves on.
5. On a crash or hang it retries on the next node, wrapping around the cluster, up to `--attempts` times. After that the task is marked **FAILED**.
6. `Report` prints each task's attempt trail and each node's success, crash and timeout counts.

Failures come from a pluggable `FailureModel`. The default random model derives each roll from *(seed, task id, attempt)* instead of one shared generator. That's why a seeded run is repeatable regardless of how threads get scheduled. The tests use scripted models to force exact crash and hang sequences.

## Project layout

| Class | Responsibility |
|-------|----------------|
| `Task` | Task id, data, `volatile` status and its attempt history |
| `WorkerNode` | A node in the cluster; keeps atomic success/crash/timeout counters |
| `WorkerThread` | `extends Thread`; runs one attempt: simulated work, then success, crash or hang |
| `Orchestrator` | Assignment, timeout-based failure detection, retry on the next node, parallel batches |
| `FailureModel` | Decides each attempt's behaviour (random with seed, or scripted in tests) |
| `Report` | Run summary: completed, recovered, failed, attempts, per-node stats |
| `Main` | Command-line options and the demo run |

## Running it

**Requirements:** JDK 21 or newer.

Plain `javac`, nothing else needed:

```bash
javac -d out $(find src/main -name '*.java')
java -cp out io.github.vaishakkr.orchestrator.Main
```

With Gradle (also runs the tests):

```bash
gradle build
java -jar build/libs/task-orchestration-fault-recovery-simulator-1.0.0.jar --nodes 5 --tasks 20 --crash-rate 0.4
```

| Option | Default | Meaning |
|--------|---------|---------|
| `--nodes N` | 3 | Worker nodes in the cluster |
| `--tasks N` | 5 | Tasks to run |
| `--crash-rate P` | 0.3 | Chance an attempt crashes (0 to 1) |
| `--hang-rate P` | 0.1 | Chance an attempt hangs (0 to 1) |
| `--attempts N` | 3 | Max attempts per task |
| `--work MS` | 500 | Simulated processing time |
| `--timeout MS` | 1500 | Wait before a node is declared hung |
| `--parallel N` | 2 | Tasks processed at the same time |
| `--seed N` | time-based | Random seed for repeatable runs |

## Tests

`OrchestratorTest` (JUnit 5) runs on Linux, macOS and Windows in CI. It covers:

- first-try success, and crash followed by retry on the next node
- hang detection: the orchestrator waits the full timeout, interrupts, then retries
- work slower than the timeout counts as a hang
- a task is marked FAILED after max attempts; retries wrap around the cluster
- one cluster runs many tasks (no `IllegalThreadStateException` from restarting a thread)
- round-robin load spreading
- a 60-task parallel batch where every attempt is accounted for in the node statistics
- same seed, same result, even with 4 tasks in parallel
- configuration validation

## Scope

This is a single-JVM simulation: nodes are threads, and failures are injected rather than real machine or network faults. The concepts are the same ones real schedulers use: timeout-based failure detection, retry with failover and per-node health tracking.

Natural next steps would be:

- heartbeats instead of a single join timeout
- exponential backoff between retries
- marking repeatedly failing nodes unhealthy and skipping them
- running workers as separate processes or containers that talk over sockets

## License

Apache License 2.0. Copyright 2026 K R Vaishak.
