package io.github.vaishakkr.orchestrator;

import java.util.ArrayList;
import java.util.List;

/**
 * Command-line entry point.
 *
 * <pre>
 * java -cp build/classes io.github.vaishakkr.orchestrator.Main [options]
 *
 *   --nodes N          worker nodes in the cluster          (default 3)
 *   --tasks N          tasks to run                         (default 5)
 *   --crash-rate P     chance an attempt crashes, 0..1      (default 0.3)
 *   --hang-rate P      chance an attempt hangs, 0..1        (default 0.1)
 *   --attempts N       max attempts per task                (default 3)
 *   --work MS          simulated processing time            (default 500)
 *   --timeout MS       time before a node is declared hung  (default 1500)
 *   --parallel N       tasks processed at the same time     (default 2)
 *   --seed N           random seed, for repeatable runs     (default: time-based)
 * </pre>
 */
public final class Main {

    private Main() {
    }

    public static void main(String[] args) {
        int nodes = 3;
        int tasks = 5;
        double crashRate = 0.3;
        double hangRate = 0.1;
        int attempts = 3;
        long work = 500;
        long timeout = 1500;
        int parallel = 2;
        long seed = System.nanoTime();

        try {
            for (int i = 0; i < args.length; i++) {
                String flag = args[i];
                if (flag.equals("--help") || flag.equals("-h")) {
                    usage();
                    return;
                }
                if (i + 1 >= args.length) {
                    throw new IllegalArgumentException("missing value for " + flag);
                }
                String value = args[++i];
                switch (flag) {
                    case "--nodes" -> nodes = Integer.parseInt(value);
                    case "--tasks" -> tasks = Integer.parseInt(value);
                    case "--crash-rate" -> crashRate = Double.parseDouble(value);
                    case "--hang-rate" -> hangRate = Double.parseDouble(value);
                    case "--attempts" -> attempts = Integer.parseInt(value);
                    case "--work" -> work = Long.parseLong(value);
                    case "--timeout" -> timeout = Long.parseLong(value);
                    case "--parallel" -> parallel = Integer.parseInt(value);
                    case "--seed" -> seed = Long.parseLong(value);
                    default -> throw new IllegalArgumentException("unknown option " + flag);
                }
            }

            EventLog log = new EventLog(System.out);
            Orchestrator orchestrator = new Orchestrator(
                    nodes,
                    FailureModel.random(crashRate, hangRate, seed),
                    new Orchestrator.Config(attempts, work, timeout, parallel),
                    log);

            System.out.printf("Cluster: %d nodes | tasks: %d | crash %.0f%% | hang %.0f%% | max attempts %d | seed %d%n%n",
                    nodes, tasks, crashRate * 100, hangRate * 100, attempts, seed);

            List<Task> batch = new ArrayList<>();
            for (int i = 1; i <= tasks; i++) {
                batch.add(new Task("t" + i, "job-" + i));
            }
            Report report = orchestrator.runAll(batch);
            System.out.print(report.render());
        } catch (IllegalArgumentException e) {
            System.err.println("error: " + e.getMessage());
            usage();
            System.exit(2);
        }
    }

    private static void usage() {
        System.err.println("""
                usage: Main [--nodes N] [--tasks N] [--crash-rate P] [--hang-rate P] [--attempts N]
                            [--work MS] [--timeout MS] [--parallel N] [--seed N]""");
    }
}
