package io.sof.driver;

import io.sof.sandbox.Exec;
import io.sof.sandbox.SandboxException;
import io.sof.sandbox.SandboxRuntime;
import io.sof.trial.TrialSpec;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The built-in "mini" agent: a small tool-calling loop (agents/mini/agent.py, Python standard
 * library only) that talks to an OpenAI-compatible endpoint, runs bash commands in the sandbox and
 * writes an ATIF v1.8 trajectory. It needs python3 in the task image.
 */
public class MiniAgentAdapter implements AgentAdapter {
    private static final String AGENT_RESOURCE = "/agents/mini/agent.py";
    private static Path extractedAgent;

    @Override
    public void setup(SandboxRuntime runtime, String sandbox, TrialSpec spec) {
        if (!runtime.exec(sandbox, List.of("python3", "--version"), Map.of(), null, 30).ok()) {
            throw new SandboxException("Agent 'mini' needs python3 in the task image");
        }
        runtime.exec(sandbox, List.of("mkdir", "-p", "/opt/sof"), Map.of(), null, 30);
        runtime.copyIn(sandbox, agentScript(), "/opt/sof/agent.py");
        try {
            Path instruction = Files.createTempFile("sof-instruction", ".md");
            try {
                Files.writeString(instruction, spec.instruction);
                runtime.copyIn(sandbox, instruction, "/opt/sof/instruction.md");
            } finally {
                Files.deleteIfExists(instruction);
            }
        } catch (IOException e) {
            throw new SandboxException("Cannot stage the instruction: " + e.getMessage());
        }
    }

    @Override
    public Outcome run(SandboxRuntime runtime, String sandbox, TrialSpec spec, String executionId) {
        Map<String, String> env = new LinkedHashMap<>();
        env.put("SOF_LLM_BASE_URL", spec.endpoint);
        // The PoC talks to a mock endpoint. In production the platform injects a per-trial gateway key here.
        env.put("SOF_LLM_API_KEY", "sk-poc-not-a-real-key");
        env.put("SOF_MODEL", spec.model);
        env.put("SOF_SESSION_ID", executionId);
        env.put("SOF_TRIAL_ID", spec.runId + "/" + spec.trialId);
        Exec.Result result =
                runtime.exec(
                        sandbox,
                        List.of(
                                "python3", "/opt/sof/agent.py",
                                "--instruction", "/opt/sof/instruction.md",
                                "--trajectory", TRAJECTORY_PATH),
                        env,
                        spec.workdir,
                        spec.agentTimeoutSec);
        if (result.timedOut) {
            return new Outcome("AGENT_TIMEOUT", "agent exceeded " + spec.agentTimeoutSec + "s");
        }
        switch (result.exitCode) {
            case 0:
                return new Outcome("COMPLETED", null);
            case 3:
                return new Outcome("RATE_LIMITED", lastLine(result.output));
            default:
                return new Outcome("AGENT_ERROR", "exit " + result.exitCode + ": " + lastLine(result.output));
        }
    }

    private static synchronized Path agentScript() {
        if (extractedAgent == null || !Files.exists(extractedAgent)) {
            try (InputStream in = MiniAgentAdapter.class.getResourceAsStream(AGENT_RESOURCE)) {
                if (in == null) {
                    throw new SandboxException("Agent script missing from the platform jar: " + AGENT_RESOURCE);
                }
                Path file = Files.createTempFile("sof-mini-agent", ".py");
                Files.copy(in, file, StandardCopyOption.REPLACE_EXISTING);
                file.toFile().deleteOnExit();
                extractedAgent = file;
            } catch (IOException e) {
                throw new SandboxException("Cannot extract the agent script: " + e.getMessage());
            }
        }
        return extractedAgent;
    }

    private static String lastLine(String output) {
        String[] lines = output.strip().split("\n");
        return lines.length == 0 ? "" : lines[lines.length - 1];
    }
}
