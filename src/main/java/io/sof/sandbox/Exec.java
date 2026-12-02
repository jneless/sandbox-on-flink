package io.sof.sandbox;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;

/** Runs a host process and captures its combined output. */
public final class Exec {
    private Exec() {}

    public static final class Result {
        public final int exitCode;
        public final String output;
        public final boolean timedOut;

        Result(int exitCode, String output, boolean timedOut) {
            this.exitCode = exitCode;
            this.output = output;
            this.timedOut = timedOut;
        }

        public boolean ok() {
            return exitCode == 0 && !timedOut;
        }
    }

    public static Result run(List<String> command, Duration timeout) {
        Process process;
        try {
            process = new ProcessBuilder(command).redirectErrorStream(true).start();
            process.getOutputStream().close();
        } catch (IOException e) {
            throw new SandboxException("Cannot start '" + command.get(0) + "': " + e.getMessage());
        }
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        Thread pump =
                new Thread(
                        () -> {
                            try {
                                process.getInputStream().transferTo(buffer);
                            } catch (IOException ignored) {
                                // The process was killed; keep what was read.
                            }
                        },
                        "exec-output");
        pump.setDaemon(true);
        pump.start();
        try {
            boolean finished = process.waitFor(timeout.toMillis(), TimeUnit.MILLISECONDS);
            if (!finished) {
                process.destroyForcibly();
                process.waitFor(5, TimeUnit.SECONDS);
            }
            pump.join(2000);
            String output;
            synchronized (buffer) {
                output = buffer.toString(StandardCharsets.UTF_8);
            }
            return new Result(finished ? process.exitValue() : -1, output, !finished);
        } catch (InterruptedException e) {
            process.destroyForcibly();
            Thread.currentThread().interrupt();
            throw new SandboxException("Interrupted while running '" + command.get(0) + "'");
        }
    }
}
