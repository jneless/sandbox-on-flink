package io.sof.spec;

import java.io.Serializable;

/**
 * Platform-side configuration, owned by the Flink platform team and never shown to benchmark
 * users. Everything about containers, resources and Flink itself lives here.
 */
public class PlatformConfig implements Serializable {
    private static final long serialVersionUID = 1L;

    public Sandbox sandbox = new Sandbox();
    public Flink flink = new Flink();

    public static class Sandbox implements Serializable {
        private static final long serialVersionUID = 1L;
        /** How sandboxes are provided. Only "docker" in the PoC; on a cluster the sandbox is the pod's second container. */
        public String runtime = "docker";
        /** Docker network the task containers join. */
        public String network = "sof-poc";
        /** Image used when a task declares neither docker_image nor a Dockerfile. */
        public String defaultImage = "python:3.12-slim";
        /** Per-sandbox resource budget when the task does not declare one. */
        public double defaultCpus = 1.0;
        public int defaultMemoryMb = 1024;
        /** Hard caps applied to whatever the task asks for. */
        public double maxCpus = 2.0;
        public int maxMemoryMb = 4096;
    }

    public static class Flink implements Serializable {
        private static final long serialVersionUID = 1L;
        /** Upper bound on concurrently running trials per run, regardless of what the user asks for. */
        public int maxParallelism = 4;
        public long checkpointIntervalMs = 5000;
    }
}
