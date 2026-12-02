package io.sof.task;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.dataformat.toml.TomlMapper;
import io.sof.spec.PlatformConfig;
import io.sof.spec.Specs.SpecException;
import io.sof.trial.TrialSpec;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

/**
 * Reads Harbor-format task directories:
 *
 * <pre>
 *   instruction.md   task.toml   environment/Dockerfile   tests/test.sh   solution/solve.sh
 * </pre>
 *
 * The returned {@link TrialSpec} carries only the task part; the composer fills in the agent part.
 */
public final class TaskLoader {
    private static final TomlMapper TOML = new TomlMapper();

    private TaskLoader() {}

    /** {@code path} is either one task directory or a directory containing task directories. */
    public static List<TrialSpec> load(Path path, PlatformConfig platform) {
        if (!Files.isDirectory(path)) {
            throw new SpecException("Task path does not exist or is not a directory: " + path);
        }
        if (isTaskDir(path)) {
            return List.of(loadOne(path, platform));
        }
        List<TrialSpec> tasks = new ArrayList<>();
        try (Stream<Path> children = Files.list(path)) {
            children.filter(TaskLoader::isTaskDir).sorted().forEach(p -> tasks.add(loadOne(p, platform)));
        } catch (IOException e) {
            throw new SpecException("Cannot list task directory " + path + ": " + e.getMessage());
        }
        if (tasks.isEmpty()) {
            throw new SpecException("No Harbor-format tasks (instruction.md) found under " + path);
        }
        return tasks;
    }

    private static boolean isTaskDir(Path dir) {
        return Files.isDirectory(dir) && Files.isRegularFile(dir.resolve("instruction.md"));
    }

    private static TrialSpec loadOne(Path dir, PlatformConfig platform) {
        TrialSpec t = new TrialSpec();
        t.taskId = dir.getFileName().toString();
        t.taskDir = dir.toAbsolutePath().normalize().toString();
        try {
            t.instruction = Files.readString(dir.resolve("instruction.md")).strip();
            JsonNode toml =
                    Files.exists(dir.resolve("task.toml"))
                            ? TOML.readTree(dir.resolve("task.toml").toFile())
                            : TOML.createObjectNode();
            JsonNode env = toml.path("environment");
            t.dockerImage = env.path("docker_image").isTextual() ? env.path("docker_image").asText() : null;
            t.hasDockerfile = Files.isRegularFile(dir.resolve("environment").resolve("Dockerfile"));
            t.workdir = env.path("workdir").asText("/app");
            t.cpus = Math.min(env.path("cpus").asDouble(platform.sandbox.defaultCpus), platform.sandbox.maxCpus);
            t.memoryMb =
                    Math.min(env.path("memory_mb").asInt(platform.sandbox.defaultMemoryMb), platform.sandbox.maxMemoryMb);
            t.agentTimeoutSec = toml.path("agent").path("timeout_sec").asInt(600);
            t.verifierTimeoutSec = toml.path("verifier").path("timeout_sec").asInt(600);
        } catch (IOException e) {
            throw new SpecException("Cannot read task " + dir + ": " + e.getMessage());
        }
        if (!Files.isRegularFile(dir.resolve("tests").resolve("test.sh"))) {
            throw new SpecException("Task " + t.taskId + " has no tests/test.sh");
        }
        return t;
    }
}
