package io.sof.sandbox;

import io.sof.spec.PlatformConfig;
import io.sof.trial.TrialSpec;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/** Sandboxes as Docker containers, driven through the docker CLI. */
public class DockerSandboxRuntime implements SandboxRuntime {
    private static final Duration SHORT = Duration.ofSeconds(60);
    private static final Duration IMAGE = Duration.ofMinutes(15);
    /** One lock per image so concurrent trials do not pull or build the same image twice. */
    private static final ConcurrentHashMap<String, Object> IMAGE_LOCKS = new ConcurrentHashMap<>();

    private final PlatformConfig.Sandbox config;

    public DockerSandboxRuntime(PlatformConfig.Sandbox config) {
        this.config = config;
    }

    @Override
    public String ensureImage(TrialSpec spec) {
        if (spec.dockerImage != null) {
            return pullIfMissing(spec.dockerImage);
        }
        if (spec.hasDockerfile) {
            Path context = Path.of(spec.taskDir, "environment");
            String tag = "sof-task/" + sanitize(spec.taskId) + ":" + hashDirectory(context);
            synchronized (IMAGE_LOCKS.computeIfAbsent(tag, k -> new Object())) {
                if (!imageExists(tag)) {
                    Exec.Result build = docker(IMAGE, "build", "-q", "-t", tag, context.toString());
                    if (!build.ok()) {
                        throw new SandboxException("Image build failed for task " + spec.taskId + ": " + tail(build.output));
                    }
                }
            }
            return tag;
        }
        return pullIfMissing(config.defaultImage);
    }

    private String pullIfMissing(String image) {
        synchronized (IMAGE_LOCKS.computeIfAbsent(image, k -> new Object())) {
            if (!imageExists(image)) {
                Exec.Result pull = docker(IMAGE, "pull", "-q", image);
                if (!pull.ok()) {
                    throw new SandboxException("Cannot pull image " + image + ": " + tail(pull.output));
                }
            }
        }
        return image;
    }

    private boolean imageExists(String image) {
        return docker(SHORT, "image", "inspect", "--format", "{{.Id}}", image).ok();
    }

    @Override
    public String start(String name, String image, double cpus, int memoryMb, Map<String, String> labels) {
        List<String> args = new ArrayList<>(List.of("run", "-d", "--name", name));
        if (config.network != null && !config.network.isBlank()) {
            args.addAll(List.of("--network", config.network));
        }
        args.addAll(List.of("--cpus", String.valueOf(cpus), "--memory", memoryMb + "m"));
        labels.forEach((k, v) -> args.addAll(List.of("--label", k + "=" + v)));
        args.addAll(List.of(image, "sleep", "infinity"));
        Exec.Result run = docker(SHORT, args.toArray(new String[0]));
        if (!run.ok()) {
            throw new SandboxException("Cannot start sandbox " + name + ": " + tail(run.output));
        }
        return name;
    }

    @Override
    public Exec.Result exec(String sandbox, List<String> command, Map<String, String> env, String workdir, int timeoutSec) {
        List<String> args = new ArrayList<>(List.of("docker", "exec"));
        env.forEach((k, v) -> args.addAll(List.of("-e", k + "=" + v)));
        if (workdir != null) {
            args.addAll(List.of("-w", workdir));
        }
        args.add(sandbox);
        // Killing the docker client does not stop the process in the container, so the timeout runs inside it.
        args.addAll(List.of("timeout", "-k", "5", String.valueOf(timeoutSec)));
        args.addAll(command);
        Exec.Result result = Exec.run(args, Duration.ofSeconds(timeoutSec + 30L));
        boolean timedOut = result.timedOut || result.exitCode == 124 || result.exitCode == 137;
        return new Exec.Result(result.exitCode, result.output, timedOut);
    }

    @Override
    public void copyIn(String sandbox, Path hostPath, String sandboxPath) {
        String source = Files.isDirectory(hostPath) ? hostPath + "/." : hostPath.toString();
        Exec.Result cp = docker(SHORT, "cp", source, sandbox + ":" + sandboxPath);
        if (!cp.ok()) {
            throw new SandboxException("Cannot copy " + hostPath + " into sandbox: " + tail(cp.output));
        }
    }

    @Override
    public void copyOut(String sandbox, String sandboxPath, Path hostDir) {
        try {
            Files.createDirectories(hostDir);
        } catch (IOException e) {
            throw new SandboxException("Cannot create " + hostDir + ": " + e.getMessage());
        }
        Exec.Result cp = docker(SHORT, "cp", sandbox + ":" + sandboxPath + "/.", hostDir.toString());
        if (!cp.ok()) {
            throw new SandboxException("Cannot copy " + sandboxPath + " out of sandbox: " + tail(cp.output));
        }
    }

    @Override
    public void remove(String sandbox) {
        docker(SHORT, "rm", "-f", sandbox);
    }

    @Override
    public void removeByLabel(String label) {
        Exec.Result ps = docker(SHORT, "ps", "-aq", "--filter", "label=" + label);
        if (!ps.ok()) {
            throw new SandboxException("Docker is not reachable: " + tail(ps.output));
        }
        for (String id : ps.output.split("\\s+")) {
            if (!id.isBlank()) {
                docker(SHORT, "rm", "-f", id);
            }
        }
    }

    private static Exec.Result docker(Duration timeout, String... args) {
        List<String> command = new ArrayList<>();
        command.add("docker");
        command.addAll(List.of(args));
        return Exec.run(command, timeout);
    }

    private static String sanitize(String s) {
        return s.toLowerCase().replaceAll("[^a-z0-9_.-]", "-");
    }

    private static String tail(String output) {
        String trimmed = output.strip();
        return trimmed.length() <= 600 ? trimmed : "..." + trimmed.substring(trimmed.length() - 600);
    }

    /** Content hash of a build context, used as the image tag so an unchanged task is built once. */
    private static String hashDirectory(Path dir) {
        try (Stream<Path> files = Files.walk(dir)) {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            for (Path file : files.filter(Files::isRegularFile).sorted().collect(Collectors.toList())) {
                digest.update(dir.relativize(file).toString().getBytes(StandardCharsets.UTF_8));
                digest.update(Files.readAllBytes(file));
            }
            return HexFormat.of().formatHex(digest.digest()).substring(0, 12);
        } catch (IOException | NoSuchAlgorithmException e) {
            throw new SandboxException("Cannot hash build context " + dir + ": " + e.getMessage());
        }
    }
}
