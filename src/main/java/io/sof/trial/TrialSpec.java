package io.sof.trial;

import java.io.Serializable;

/** Everything a TaskManager needs to run one trial: (task, agent, model, attempt). */
public class TrialSpec implements Serializable {
    private static final long serialVersionUID = 1L;

    public String runId;
    public String trialId;

    // task
    public String taskId;
    /** Absolute path of the Harbor-format task directory. */
    public String taskDir;
    public String instruction;
    /** Prebuilt image, or null when the task ships environment/Dockerfile. */
    public String dockerImage;
    public boolean hasDockerfile;
    public String workdir;
    public double cpus;
    public int memoryMb;
    public int agentTimeoutSec;
    public int verifierTimeoutSec;

    // agent
    public String agentName;
    public String model;
    public String endpoint;
    public int attempt;
}
