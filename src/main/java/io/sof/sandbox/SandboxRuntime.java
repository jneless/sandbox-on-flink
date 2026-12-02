package io.sof.sandbox;

import io.sof.trial.TrialSpec;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

/**
 * How a TaskManager gets, operates and discards the sandbox of a trial. This is a platform-side
 * extension point. The PoC ships a Docker implementation. On a cluster the sandbox is the second
 * container of the TaskManager pod, started by Kubernetes: there "start" means waiting for that
 * container to come up with the trial's image, and "exec" goes through a small runner inside it.
 */
public interface SandboxRuntime {

    /** Makes the task image available locally (pull or build) and returns its reference. */
    String ensureImage(TrialSpec spec);

    /** Starts a sandbox and returns its id. */
    String start(String name, String image, double cpus, int memoryMb, Map<String, String> labels);

    /** Runs a command inside the sandbox. The command is killed after {@code timeoutSec}. */
    Exec.Result exec(String sandbox, List<String> command, Map<String, String> env, String workdir, int timeoutSec);

    /** Copies a host file to a path in the sandbox, or the contents of a host directory into a sandbox directory. */
    void copyIn(String sandbox, Path hostPath, String sandboxPath);

    /** Copies a sandbox directory to the host. */
    void copyOut(String sandbox, String sandboxPath, Path hostDir);

    void remove(String sandbox);

    /** Removes every sandbox carrying the label, for example leftovers of an interrupted execution. */
    void removeByLabel(String label);
}
