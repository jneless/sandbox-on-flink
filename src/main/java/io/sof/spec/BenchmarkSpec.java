package io.sof.spec;

import java.util.ArrayList;
import java.util.List;

/**
 * The user-facing YAML. It describes what to evaluate and where the ATIF trajectories go, and
 * nothing else: no Flink, Kubernetes or container settings. Unknown keys are rejected, so platform
 * concerns cannot leak into it.
 */
public class BenchmarkSpec {
    public Benchmark benchmark;
    public Sink sink;
    public Pipeline pipeline = new Pipeline();

    public static class Benchmark {
        /** Where the tasks come from. Each entry is a Harbor-format task directory or a directory of them. */
        public List<TaskSource> tasks = new ArrayList<>();
        /** Agent and model combinations to evaluate. */
        public List<AgentSpec> agents = new ArrayList<>();
        /** How many times each (task, agent, model) combination is sampled. */
        public int attempts = 1;
    }

    public static class TaskSource {
        public String path;
    }

    public static class AgentSpec {
        public String name;
        public String model;
        /** OpenAI-compatible base URL of the model endpoint, as reachable from the sandbox. */
        public String endpoint;
    }

    public static class Sink {
        /** Only "lance" in the PoC. */
        public String type;
        /** Directory that receives the Lance tables. */
        public String path;
    }

    public static class Pipeline {
        public String name = "benchmark";
        /** Upper bound on concurrently running trials. The platform may lower it. */
        public Integer maxConcurrency;
        public Retry retry = new Retry();
    }

    public static class Retry {
        /** Application-level retries per trial. */
        public int max = 0;
        /** Terminal statuses that are retried. */
        public List<String> on = new ArrayList<>(List.of("ENV_ERROR", "RATE_LIMITED"));
    }
}
