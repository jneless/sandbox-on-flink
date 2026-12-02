package io.sof.compile;

import io.sof.trial.TrialSpec;

import java.nio.file.Path;
import java.util.List;

/** The result of compiling a benchmark YAML against the platform config. */
public class RunPlan {
    public final String runId;
    public final List<TrialSpec> trials;
    public final int taskCount;
    public final int agentCount;
    public final int attempts;
    /** Number of trials that run at the same time; also the parallelism of the trial source. */
    public final int parallelism;
    public final Path sinkPath;
    public final Path artifactsPath;

    public RunPlan(
            String runId,
            List<TrialSpec> trials,
            int taskCount,
            int agentCount,
            int attempts,
            int parallelism,
            Path sinkPath,
            Path artifactsPath) {
        this.runId = runId;
        this.trials = trials;
        this.taskCount = taskCount;
        this.agentCount = agentCount;
        this.attempts = attempts;
        this.parallelism = parallelism;
        this.sinkPath = sinkPath;
        this.artifactsPath = artifactsPath;
    }
}
