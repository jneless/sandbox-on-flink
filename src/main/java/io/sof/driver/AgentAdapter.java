package io.sof.driver;

import io.sof.sandbox.SandboxException;
import io.sof.sandbox.SandboxRuntime;
import io.sof.trial.TrialSpec;

/**
 * How a particular agent is installed into a sandbox and started. The agent must leave an ATIF
 * trajectory at {@link #TRAJECTORY_PATH}.
 */
public interface AgentAdapter {
    String TRAJECTORY_PATH = "/logs/agent/trajectory.json";

    void setup(SandboxRuntime runtime, String sandbox, TrialSpec spec);

    Outcome run(SandboxRuntime runtime, String sandbox, TrialSpec spec, String executionId);

    final class Outcome {
        /** COMPLETED, AGENT_TIMEOUT, AGENT_ERROR or RATE_LIMITED. */
        public final String status;
        public final String message;

        public Outcome(String status, String message) {
            this.status = status;
            this.message = message;
        }
    }

    static AgentAdapter forName(String name) {
        if ("mini".equals(name)) {
            return new MiniAgentAdapter();
        }
        throw new SandboxException("Unknown agent '" + name + "'. The PoC ships only 'mini'.");
    }
}
