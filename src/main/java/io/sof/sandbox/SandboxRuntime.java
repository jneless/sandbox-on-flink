package io.sof.sandbox;

import io.sof.trial.TrialSpec;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

/**
 * The container runtime a TaskManager uses to host trial sandboxes. This is a platform-side
 * extension point: the PoC ships a Docker implementation, production runs the same calls against
 * the runtime inside the Kata-based TaskManager pod.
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
