package io.sof.driver;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.sof.sandbox.DockerSandboxRuntime;
import io.sof.sandbox.Exec;
import io.sof.sandbox.SandboxException;
import io.sof.sandbox.SandboxRuntime;
import io.sof.source.TrialSplit;
import io.sof.spec.PlatformConfig;
import io.sof.trial.Json;
import io.sof.trial.TrialOutput;
import io.sof.trial.TrialSpec;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.InetAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Consumer;

/**
 * Runs a trial without depending on Harbor:
 *
 * <pre>
 *   ENV_STARTING -> AGENT_SETUP -> AGENT_RUNNING -> VERIFYING -> UPLOADING -> terminal status
 * </pre>
 *
 * Everything that happens inside the trial is reported as data. Each call is one execution with
 * its own execution id, so a rerun after a retry or a recovery never collides with earlier rows.
 */
public class NativeTrialDriver implements TrialDriver {
    private static final Logger LOG = LoggerFactory.getLogger(NativeTrialDriver.class);

    private final SandboxRuntime runtime;
    private final Path artifactsRoot;
    private volatile String currentSandbox;

    public NativeTrialDriver(PlatformConfig platform, String artifactsDir) {
        this.runtime = new DockerSandboxRuntime(platform.sandbox);
        this.artifactsRoot = Path.of(artifactsDir);
    }

    @Override
    public void run(TrialSplit split, Consumer<TrialOutput> out) {
        TrialSpec spec = split.spec;
        String executionId = UUID.randomUUID().toString().substring(0, 8);
        Path artifacts = artifactsRoot.resolve(spec.runId).resolve(spec.trialId).resolve(executionId);
        long startedAt = System.currentTimeMillis();

        ObjectNode result = ids(spec, executionId);
        result.put("retries_used", split.retriesUsed);
        result.put("started_at", startedAt);
        result.put("artifacts_uri", artifacts.toUri().toString());
        result.put("host", hostName());

        String status = "INTERNAL_ERROR";
        String error = null;
        String sandbox = null;
        try {
            event(out, spec, executionId, "ENV_STARTING", null);
            // An execution of this trial that was interrupted by a failure may have left its sandbox behind.
            String trialLabel = "sof.trial=" + spec.runId + "/" + spec.trialId;
            runtime.removeByLabel(trialLabel);
            String image = runtime.ensureImage(spec);
            sandbox =
                    runtime.start(
                            "sof-" + executionId,
                            image,
                            spec.cpus,
                            spec.memoryMb,
                            Map.of("sof.run", spec.runId, "sof.trial", spec.runId + "/" + spec.trialId));
            currentSandbox = sandbox;
            runtime.exec(sandbox, List.of("mkdir", "-p", spec.workdir, "/logs/agent", "/logs/verifier"), Map.of(), null, 30);

            event(out, spec, executionId, "AGENT_SETUP", image);
            AgentAdapter agent = AgentAdapter.forName(spec.agentName);
            agent.setup(runtime, sandbox, spec);

            event(out, spec, executionId, "AGENT_RUNNING", null);
            long agentStarted = System.currentTimeMillis();
            AgentAdapter.Outcome outcome = agent.run(runtime, sandbox, spec, executionId);
            result.put("agent_duration_ms", System.currentTimeMillis() - agentStarted);

            boolean verified = false;
            if (!"RATE_LIMITED".equals(outcome.status)) {
                // A timed-out or failed agent may still have changed the sandbox; score whatever state it left.
                event(out, spec, executionId, "VERIFYING", null);
                verified = verify(sandbox, spec, result);
            }

            event(out, spec, executionId, "UPLOADING", null);
            runtime.copyOut(sandbox, "/logs", artifacts.resolve("logs"));
            emitTrajectory(out, spec, executionId, artifacts.resolve("logs/agent/trajectory.json"), result);

            if (!"COMPLETED".equals(outcome.status)) {
                status = outcome.status;
                error = outcome.message;
            } else if (!verified) {
                status = "VERIFIER_ERROR";
                error = "tests/test.sh did not write /logs/verifier/reward.json or reward.txt";
            } else {
                status = "COMPLETED";
            }
        } catch (SandboxException e) {
            status = Thread.currentThread().isInterrupted() ? "CANCELLED" : "ENV_ERROR";
            error = e.getMessage();
        } catch (Throwable t) {
            LOG.error("Trial {} failed unexpectedly", spec.trialId, t);
            error = t.toString();
        } finally {
            if (sandbox != null) {
                // Clean up even when the worker thread was interrupted by a shutdown.
                boolean interrupted = Thread.interrupted();
                try {
                    runtime.remove(sandbox);
                } catch (RuntimeException e) {
                    LOG.warn("Could not remove sandbox {}: {}", sandbox, e.getMessage());
                }
                currentSandbox = null;
                if (interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
            result.put("status", status);
            result.put("error_message", error);
            result.put("finished_at", System.currentTimeMillis());
            out.accept(new TrialOutput(TrialOutput.RESULT, spec.trialId, executionId, status, result.toString()));
        }
    }

    @Override
    public void close() {
        String sandbox = currentSandbox;
        if (sandbox != null) {
            try {
                runtime.remove(sandbox);
            } catch (RuntimeException e) {
                LOG.warn("Could not remove sandbox {}: {}", sandbox, e.getMessage());
            }
        }
    }

    /** Uploads tests/ only now, so the agent never sees them, then runs tests/test.sh. Returns whether a reward was produced. */
    private boolean verify(String sandbox, TrialSpec spec, ObjectNode result) {
        runtime.exec(sandbox, List.of("mkdir", "-p", "/tests"), Map.of(), null, 30);
        runtime.copyIn(sandbox, Path.of(spec.taskDir, "tests"), "/tests");
        runtime.exec(
                sandbox,
                List.of("bash", "-c", "bash /tests/test.sh > /logs/verifier/test-output.txt 2>&1"),
                Map.of(),
                spec.workdir,
                spec.verifierTimeoutSec);

        ObjectNode rewards = Json.MAPPER.createObjectNode();
        Exec.Result json = runtime.exec(sandbox, List.of("cat", "/logs/verifier/reward.json"), Map.of(), null, 30);
        if (json.ok()) {
            try {
                Iterator<Map.Entry<String, JsonNode>> fields = Json.MAPPER.readTree(json.output).fields();
                while (fields.hasNext()) {
                    Map.Entry<String, JsonNode> field = fields.next();
                    if (field.getValue().isNumber()) {
                        rewards.put(field.getKey(), field.getValue().asDouble());
                    }
                }
            } catch (IOException e) {
                // Fall through to reward.txt.
            }
        }
        if (rewards.isEmpty()) {
            Exec.Result txt = runtime.exec(sandbox, List.of("cat", "/logs/verifier/reward.txt"), Map.of(), null, 30);
            if (txt.ok()) {
                try {
                    rewards.put("reward", Double.parseDouble(txt.output.strip()));
                } catch (NumberFormatException e) {
                    // No usable reward.
                }
            }
        }
        if (rewards.isEmpty()) {
            return false;
        }
        JsonNode primary = rewards.has("reward") ? rewards.get("reward") : rewards.elements().next();
        result.put("reward", primary.asDouble());
        result.put("rewards_json", rewards.toString());
        return true;
    }

    /** Reads the ATIF trajectory the agent left behind and emits one record per step. */
    private void emitTrajectory(
            Consumer<TrialOutput> out, TrialSpec spec, String executionId, Path trajectoryFile, ObjectNode result)
            throws IOException {
        if (!Files.isRegularFile(trajectoryFile)) {
            return;
        }
        JsonNode trajectory = Json.MAPPER.readTree(trajectoryFile.toFile());
        JsonNode steps = trajectory.path("steps");
        JsonNode totals = trajectory.path("final_metrics");
        result.put("atif_schema_version", trajectory.path("schema_version").asText(null));
        result.put("agent_version", trajectory.path("agent").path("version").asText(null));
        result.put("total_steps", steps.size());
        result.put("total_prompt_tokens", totals.path("total_prompt_tokens").asLong(0));
        result.put("total_completion_tokens", totals.path("total_completion_tokens").asLong(0));
        result.put("total_cached_tokens", totals.path("total_cached_tokens").asLong(0));
        result.put("total_cost_usd", totals.path("total_cost_usd").asDouble(0));
        result.put("atif_json", trajectory.toString());

        for (JsonNode step : steps) {
            ObjectNode row = ids(spec, executionId);
            row.put("step_id", step.path("step_id").asInt());
            row.put("ts", parseTimestamp(step.path("timestamp").asText(null)));
            row.put("source", step.path("source").asText(null));
            row.put("step_model_name", step.path("model_name").asText(null));
            JsonNode message = step.path("message");
            row.put("message", message.isMissingNode() || message.isNull() ? null : message.isTextual() ? message.asText() : message.toString());
            row.put("reasoning_content", step.path("reasoning_content").asText(null));
            JsonNode toolCalls = step.path("tool_calls");
            row.put("tool_call_count", toolCalls.isArray() ? toolCalls.size() : 0);
            row.put("tool_calls_json", toolCalls.isArray() ? toolCalls.toString() : null);
            JsonNode observation = step.path("observation");
            row.put("observation_json", observation.isObject() ? observation.toString() : null);
            JsonNode metrics = step.path("metrics");
            row.put("prompt_tokens", metrics.has("prompt_tokens") ? (Long) metrics.get("prompt_tokens").asLong() : null);
            row.put("completion_tokens", metrics.has("completion_tokens") ? (Long) metrics.get("completion_tokens").asLong() : null);
            row.put("cached_tokens", metrics.has("cached_tokens") ? (Long) metrics.get("cached_tokens").asLong() : null);
            row.put("cost_usd", metrics.has("cost_usd") ? (Double) metrics.get("cost_usd").asDouble() : null);
            out.accept(new TrialOutput(TrialOutput.STEP, spec.trialId, executionId, null, row.toString()));
        }
    }

    private static void event(Consumer<TrialOutput> out, TrialSpec spec, String executionId, String phase, String detail) {
        ObjectNode row = Json.MAPPER.createObjectNode();
        row.put("run_id", spec.runId);
        row.put("trial_id", spec.trialId);
        row.put("execution_id", executionId);
        row.put("ts", System.currentTimeMillis());
        row.put("phase", phase);
        row.put("detail", detail);
        out.accept(new TrialOutput(TrialOutput.EVENT, spec.trialId, executionId, null, row.toString()));
    }

    private static ObjectNode ids(TrialSpec spec, String executionId) {
        ObjectNode node = Json.MAPPER.createObjectNode();
        node.put("run_id", spec.runId);
        node.put("trial_id", spec.trialId);
        node.put("execution_id", executionId);
        node.put("task_id", spec.taskId);
        node.put("agent_name", spec.agentName);
        node.put("model_name", spec.model);
        node.put("attempt", spec.attempt);
        return node;
    }

    private static Long parseTimestamp(String iso) {
        try {
            return iso == null ? null : Instant.parse(iso).toEpochMilli();
        } catch (RuntimeException e) {
            return null;
        }
    }

    private static String hostName() {
        try {
            return InetAddress.getLocalHost().getHostName();
        } catch (IOException e) {
            return "unknown";
        }
    }
}
