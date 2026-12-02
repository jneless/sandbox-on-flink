package io.sof.service;

import io.sof.compile.Composer;
import io.sof.compile.RunPlan;
import io.sof.sandbox.Exec;
import io.sof.sink.LanceTables;
import io.sof.spec.BenchmarkSpec;
import io.sof.spec.PlatformConfig;
import io.sof.spec.Specs;
import org.apache.flink.core.execution.JobClient;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/**
 * The YAML service: accepts a benchmark YAML, compiles it against the platform config, submits the
 * Flink job and reports progress. Both the CLI and the HTTP endpoint go through this class.
 *
 * <p>The service holds no run state of its own that matters: progress is read from the output
 * tables, and the job state from Flink.
 */
public class RunService {
    private final PlatformConfig platform;
    private final Map<String, Run> runs = new ConcurrentHashMap<>();

    public RunService(PlatformConfig platform) {
        this.platform = platform;
    }

    public static class Run {
        public final RunPlan plan;
        public final JobClient client;
        /** Set when the job ends; the embedded cluster cannot be asked for its status after that. */
        private volatile String terminalState;

        Run(RunPlan plan, JobClient client) {
            this.plan = plan;
            this.client = client;
            client.getJobExecutionResult()
                    .whenComplete((result, error) -> terminalState = error == null ? "FINISHED" : "FAILED");
        }
    }

    public Run submit(String yaml, Path baseDir) throws Exception {
        BenchmarkSpec spec = Specs.parseBenchmark(yaml);
        RunPlan plan = Composer.plan(spec, platform, baseDir);
        preflight();
        JobClient client = Composer.submit(plan, spec, platform);
        Run run = new Run(plan, client);
        runs.put(plan.runId, run);
        return run;
    }

    public List<String> runIds() {
        return new ArrayList<>(runs.keySet());
    }

    /** Status as shown to the user: no Flink vocabulary beyond a coarse state. */
    public Map<String, Object> status(String runId) {
        Run run = runs.get(runId);
        if (run == null) {
            return null;
        }
        Map<String, Object> status = new LinkedHashMap<>();
        status.put("run_id", runId);
        status.put("state", state(run));
        status.put("trials_total", run.plan.trials.size());
        status.put("sink_path", run.plan.sinkPath.toString());

        Map<String, Integer> byStatus = new LinkedHashMap<>();
        java.util.Set<String> finishedTrials = new java.util.HashSet<>();
        for (Map<String, Object> row : LanceTables.readExecutions(run.plan.sinkPath, runId)) {
            byStatus.merge(String.valueOf(row.get("status")), 1, Integer::sum);
            finishedTrials.add(String.valueOf(row.get("trial_id")));
        }
        status.put("trials_with_results", finishedTrials.size());
        status.put("executions_by_status", byStatus);
        return status;
    }

    private static String state(Run run) {
        if (run.terminalState != null) {
            return run.terminalState;
        }
        try {
            switch (run.client.getJobStatus().get(10, TimeUnit.SECONDS)) {
                case FINISHED:
                    return "FINISHED";
                case FAILED:
                    return "FAILED";
                case CANCELED:
                case CANCELLING:
                    return "CANCELED";
                default:
                    return "RUNNING";
            }
        } catch (Exception e) {
            // The embedded cluster is shutting down; the terminal state arrives through the result future.
            return run.terminalState != null ? run.terminalState : "RUNNING";
        }
    }

    /** The platform cannot accept runs right now. Not the user's fault, unlike a {@link SpecException}. */
    public static class PlatformUnavailableException extends RuntimeException {
        private static final long serialVersionUID = 1L;

        public PlatformUnavailableException(String message) {
            super(message);
        }
    }

    /** Fails fast with a readable message when the container runtime is not usable. */
    private void preflight() {
        Exec.Result version = Exec.run(List.of("docker", "version", "--format", "{{.Server.Version}}"), Duration.ofSeconds(20));
        if (!version.ok()) {
            throw new PlatformUnavailableException("The platform's container runtime is not available: Docker is not running.");
        }
        String network = platform.sandbox.network;
        if (network != null && !network.isBlank()) {
            Exec.Result inspect = Exec.run(List.of("docker", "network", "inspect", network), Duration.ofSeconds(20));
            if (!inspect.ok()) {
                throw new PlatformUnavailableException(
                        "Docker network '" + network + "' does not exist. Start the PoC environment first: poc/mock-llm/start.sh");
            }
        }
    }
}
