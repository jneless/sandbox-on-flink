package io.sof.cli;

import io.sof.service.HttpService;
import io.sof.service.RunService;
import io.sof.sink.LanceTables;
import io.sof.spec.PlatformConfig;
import io.sof.spec.Specs;
import io.sof.spec.Specs.SpecException;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

/** Command line entry point: {@code sof run}, {@code sof serve}, {@code sof show}. */
public final class Main {
    private Main() {}

    public static void main(String[] args) {
        int code;
        try {
            code = dispatch(args);
        } catch (SpecException e) {
            System.err.println(e.getMessage());
            code = 2;
        } catch (RunService.PlatformUnavailableException e) {
            System.err.println(e.getMessage());
            code = 3;
        } catch (Exception e) {
            e.printStackTrace();
            code = 1;
        }
        System.exit(code);
    }

    private static int dispatch(String[] args) throws Exception {
        if (args.length == 0) {
            return usage();
        }
        switch (args[0]) {
            case "run":
                return args.length < 2 ? usage() : run(Path.of(args[1]), option(args, "--platform"));
            case "serve":
                return serve(Integer.parseInt(optionOr(args, "--port", "8088")), option(args, "--platform"));
            case "show":
                return args.length < 2 ? usage() : show(Path.of(expandHome(args[1])), option(args, "--run"));
            case "export":
                return args.length < 2 ? usage() : export(Path.of(expandHome(args[1])), option(args, "--run"));
            default:
                return usage();
        }
    }

    private static int usage() {
        System.err.println(
                String.join(
                        "\n",
                        "Usage:",
                        "  sof run <benchmark.yaml>        run a benchmark and wait for it to finish",
                        "  sof serve [--port 8088]         start the YAML service (POST /v1/runs)",
                        "  sof show <lance-dir> [--run ID]  print the trial results stored in the Lance tables",
                        "  sof export <lance-dir> [--run ID]  dump the three Lance tables as JSON",
                        "",
                        "Platform operators can pass --platform <platform.yaml>; the default is conf/platform.yaml."));
        return 2;
    }

    private static int run(Path yamlFile, String platformFile) throws Exception {
        Path file = yamlFile.toAbsolutePath().normalize();
        if (!Files.isRegularFile(file)) {
            throw new SpecException("No such file: " + file);
        }
        RunService service = new RunService(platform(platformFile));
        RunService.Run run = service.submit(Files.readString(file), file.getParent());

        System.out.printf(
                "Run %s: %d tasks x %d agents x %d attempts = %d trials, %d at a time%n",
                run.plan.runId,
                run.plan.taskCount,
                run.plan.agentCount,
                run.plan.attempts,
                run.plan.trials.size(),
                run.plan.parallelism);
        System.out.println("Trajectories go to " + run.plan.sinkPath);
        System.out.println();

        boolean failed = false;
        try {
            run.client.getJobExecutionResult().get();
        } catch (Exception e) {
            failed = true;
            System.err.println("The run failed: " + rootCause(e));
        }

        System.out.println();
        printResults(run.plan.sinkPath, run.plan.runId);
        return failed ? 1 : 0;
    }

    private static int serve(int port, String platformFile) throws Exception {
        Path baseDir = Path.of("").toAbsolutePath();
        new HttpService(new RunService(platform(platformFile)), baseDir).start(port);
        System.out.println("YAML service listening on http://127.0.0.1:" + port);
        System.out.println("  submit:  curl -X POST --data-binary @examples/benchmark.yaml http://127.0.0.1:" + port + "/v1/runs");
        System.out.println("  status:  curl http://127.0.0.1:" + port + "/v1/runs/<run_id>");
        System.out.println("Relative task paths in a submitted YAML are resolved against " + baseDir);
        Thread.currentThread().join();
        return 0;
    }

    private static int show(Path lanceDir, String runId) {
        printResults(lanceDir, runId);
        return 0;
    }

    /** Dumps all three tables as one JSON document on stdout. */
    private static int export(Path lanceDir, String runId) throws Exception {
        Map<String, Object> dump = new java.util.LinkedHashMap<>();
        for (String table : LanceTables.TABLES.keySet()) {
            dump.put(table, LanceTables.readTable(lanceDir, table, null, runId));
        }
        System.out.println(io.sof.trial.Json.MAPPER.writeValueAsString(dump));
        return 0;
    }

    private static void printResults(Path lanceDir, String runId) {
        List<Map<String, Object>> rows = LanceTables.readExecutions(lanceDir, runId);
        if (rows.isEmpty()) {
            System.out.println("No trial results in " + lanceDir + (runId == null ? "" : " for run " + runId));
            return;
        }
        String format = "%-18s %-13s %-12s %-3s %-9s %-15s %-6s %-5s %-7s%n";
        System.out.printf(format, "RUN", "TASK", "MODEL", "ATT", "EXECUTION", "STATUS", "REWARD", "STEPS", "TOKENS");
        for (Map<String, Object> row : rows) {
            long tokens = number(row.get("total_prompt_tokens")) + number(row.get("total_completion_tokens"));
            System.out.printf(
                    format,
                    abbreviate(String.valueOf(row.get("run_id")), 18),
                    row.get("task_id"),
                    row.get("model_name"),
                    row.get("attempt"),
                    row.get("execution_id"),
                    row.get("status"),
                    row.get("reward") == null ? "-" : row.get("reward"),
                    row.get("total_steps") == null ? "-" : row.get("total_steps"),
                    tokens == 0 ? "-" : tokens);
        }
        System.out.println();
        for (String table : LanceTables.TABLES.keySet()) {
            System.out.printf("%-18s %6d rows   %s%n", table, LanceTables.countRows(lanceDir, table), LanceTables.tablePath(lanceDir, table));
        }
    }

    private static PlatformConfig platform(String file) {
        if (file != null) {
            return Specs.loadPlatform(Path.of(file));
        }
        String home = System.getProperty("sof.home", ".");
        return Specs.loadPlatform(Path.of(home, "conf", "platform.yaml"));
    }

    private static String option(String[] args, String name) {
        for (int i = 0; i < args.length - 1; i++) {
            if (args[i].equals(name)) {
                return args[i + 1];
            }
        }
        return null;
    }

    private static String optionOr(String[] args, String name, String fallback) {
        String value = option(args, name);
        return value == null ? fallback : value;
    }

    private static String expandHome(String path) {
        return path.equals("~") || path.startsWith("~/") ? System.getProperty("user.home") + path.substring(1) : path;
    }

    private static long number(Object value) {
        return value instanceof Number ? ((Number) value).longValue() : 0L;
    }

    private static String abbreviate(String s, int max) {
        return s.length() <= max ? s : s.substring(0, max - 1) + "~";
    }

    private static String rootCause(Throwable t) {
        while (t.getCause() != null) {
            t = t.getCause();
        }
        return t.toString();
    }
}
