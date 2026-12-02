package io.sof.compile;

import io.sof.sink.LanceSink;
import io.sof.sink.LanceTables;
import io.sof.source.TrialSource;
import io.sof.spec.BenchmarkSpec;
import io.sof.spec.PlatformConfig;
import io.sof.spec.Specs.SpecException;
import io.sof.task.TaskLoader;
import io.sof.trial.Json;
import io.sof.trial.TrialOutput;
import io.sof.trial.TrialSpec;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import java.nio.file.Path;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Turns a user's benchmark YAML into a Flink job, the same way the Flink CDC composer turns a
 * pipeline YAML into a DataStream job. The user never sees anything below this class.
 */
public final class Composer {
    private Composer() {}

    /** Expands tasks x agents x attempts into trials and decides the parallelism. */
    public static RunPlan plan(BenchmarkSpec spec, PlatformConfig platform, Path baseDir) {
        String runId =
                sanitize(spec.pipeline.name) + "-" + LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss"));

        List<TrialSpec> tasks = new ArrayList<>();
        Set<String> taskIds = new HashSet<>();
        for (BenchmarkSpec.TaskSource source : spec.benchmark.tasks) {
            for (TrialSpec task : TaskLoader.load(resolve(baseDir, source.path), platform)) {
                if (!taskIds.add(task.taskId)) {
                    throw new SpecException("Task id '" + task.taskId + "' appears more than once");
                }
                tasks.add(task);
            }
        }

        List<TrialSpec> trials = new ArrayList<>();
        Set<String> trialIds = new HashSet<>();
        for (TrialSpec task : tasks) {
            for (BenchmarkSpec.AgentSpec agent : spec.benchmark.agents) {
                for (int attempt = 1; attempt <= spec.benchmark.attempts; attempt++) {
                    TrialSpec trial = Json.MAPPER.convertValue(task, TrialSpec.class);
                    trial.runId = runId;
                    trial.agentName = agent.name;
                    trial.model = agent.model;
                    trial.endpoint = agent.endpoint;
                    trial.attempt = attempt;
                    trial.trialId = sanitize(task.taskId + "." + agent.name + "." + agent.model + ".a" + attempt);
                    if (!trialIds.add(trial.trialId)) {
                        throw new SpecException(
                                "Agent '" + agent.name + "' with model '" + agent.model + "' is listed more than once");
                    }
                    trials.add(trial);
                }
            }
        }

        int parallelism = Math.min(platform.flink.maxParallelism, trials.size());
        if (spec.pipeline.maxConcurrency != null) {
            parallelism = Math.min(parallelism, spec.pipeline.maxConcurrency);
        }
        parallelism = Math.max(1, parallelism);

        Path sinkPath = expandHome(spec.sink.path).toAbsolutePath().normalize();
        return new RunPlan(
                runId,
                trials,
                tasks.size(),
                spec.benchmark.agents.size(),
                spec.benchmark.attempts,
                parallelism,
                sinkPath,
                sinkPath.resolve("_artifacts"));
    }

    /**
     * Builds and submits the job. The PoC runs it on an embedded Flink MiniCluster; on the platform
     * the same job graph is submitted to the Flink cluster through the Kubernetes operator.
     *
     * <pre>
     *   TrialSource  -> forward ->  LanceSink writer  -> forward ->  LanceSink committer
     * </pre>
     *
     * All three run with the same parallelism (the number of concurrent trials) and are connected by
     * forward edges only, so each parallel chain is independent of the others. This works because
     * concurrent appends to a Lance table do not conflict; a sink with a single global committer
     * would tie the chains together.
     */
    public static JobClient submit(RunPlan plan, BenchmarkSpec spec, PlatformConfig platform) throws Exception {
        Configuration conf =
                Configuration.fromMap(
                        Map.of(
                                // A failing checkpoint must not restart the job and with it every running trial.
                                "execution.checkpointing.tolerable-failed-checkpoints", "1000000",
                                "restart-strategy.type", "fixed-delay",
                                "restart-strategy.fixed-delay.attempts", "3",
                                "restart-strategy.fixed-delay.delay", "2 s"));
        StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironment(plan.parallelism, conf);
        // Streaming mode with a bounded source: results are committed at every checkpoint, not only at the end.
        env.setRuntimeMode(RuntimeExecutionMode.STREAMING);
        env.enableCheckpointing(platform.flink.checkpointIntervalMs);

        TrialSource source =
                new TrialSource(
                        plan.trials, platform, plan.artifactsPath.toString(), spec.pipeline.retry.max, spec.pipeline.retry.on);

        // The output tables are created once here, before any writer starts.
        LanceTables.createMissingTables(plan.sinkPath);

        env.fromSource(source, WatermarkStrategy.noWatermarks(), "trials", TypeInformation.of(TrialOutput.class))
                .setParallelism(plan.parallelism)
                .sinkTo(new LanceSink(plan.sinkPath.toString()))
                .setParallelism(plan.parallelism)
                .name("lance");

        return env.executeAsync("sof-" + plan.runId);
    }

    private static Path resolve(Path baseDir, String path) {
        Path p = expandHome(path);
        return p.isAbsolute() ? p : baseDir.resolve(p).normalize();
    }

    private static Path expandHome(String path) {
        if (path.equals("~") || path.startsWith("~/")) {
            return Path.of(System.getProperty("user.home") + path.substring(1));
        }
        return Path.of(path);
    }

    private static String sanitize(String s) {
        return s.replaceAll("[^A-Za-z0-9_.-]", "-");
    }
}
