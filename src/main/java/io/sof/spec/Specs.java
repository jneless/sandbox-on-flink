package io.sof.spec;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/** Loads and validates the user YAML and the platform config. */
public final class Specs {
    private static final ObjectMapper YAML =
            new ObjectMapper(new YAMLFactory())
                    .setPropertyNamingStrategy(PropertyNamingStrategies.KEBAB_CASE)
                    .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, true);

    private Specs() {}

    public static BenchmarkSpec parseBenchmark(String yaml) {
        BenchmarkSpec spec;
        try {
            spec = YAML.readValue(yaml, BenchmarkSpec.class);
        } catch (com.fasterxml.jackson.databind.exc.UnrecognizedPropertyException e) {
            throw new SpecException(
                    "Invalid benchmark YAML: unknown key '" + e.getPropertyName() + "' (line " + e.getLocation().getLineNr()
                            + "). Allowed here: " + e.getKnownPropertyIds());
        } catch (IOException e) {
            throw new SpecException("Invalid benchmark YAML: " + e.getMessage());
        }
        validate(spec);
        return spec;
    }

    public static PlatformConfig loadPlatform(Path file) {
        if (file == null || !Files.exists(file)) {
            return new PlatformConfig();
        }
        try {
            PlatformConfig config = YAML.readValue(Files.readString(file), PlatformConfig.class);
            return config == null ? new PlatformConfig() : config;
        } catch (IOException e) {
            throw new SpecException("Invalid platform config " + file + ": " + e.getMessage());
        }
    }

    private static void validate(BenchmarkSpec spec) {
        List<String> errors = new ArrayList<>();
        if (spec == null) {
            throw new SpecException("Benchmark YAML is empty");
        }
        if (spec.benchmark == null) {
            errors.add("'benchmark' section is required");
        } else {
            if (spec.benchmark.tasks.isEmpty()) {
                errors.add("'benchmark.tasks' needs at least one entry");
            }
            for (BenchmarkSpec.TaskSource t : spec.benchmark.tasks) {
                if (t.path == null || t.path.isBlank()) {
                    errors.add("each 'benchmark.tasks' entry needs a 'path'");
                }
            }
            if (spec.benchmark.agents.isEmpty()) {
                errors.add("'benchmark.agents' needs at least one entry");
            }
            for (BenchmarkSpec.AgentSpec a : spec.benchmark.agents) {
                if (a.name == null || a.model == null || a.endpoint == null) {
                    errors.add("each 'benchmark.agents' entry needs 'name', 'model' and 'endpoint'");
                }
            }
            if (spec.benchmark.attempts < 1) {
                errors.add("'benchmark.attempts' must be at least 1");
            }
        }
        if (spec.sink == null || spec.sink.path == null || spec.sink.path.isBlank()) {
            errors.add("'sink.path' is required");
        } else if (!"lance".equals(spec.sink.type)) {
            errors.add("'sink.type' must be 'lance' in this PoC");
        }
        if (!errors.isEmpty()) {
            throw new SpecException("Invalid benchmark YAML:\n  - " + String.join("\n  - ", errors));
        }
    }

    /** A problem with the YAML that the user can fix. */
    public static class SpecException extends RuntimeException {
        private static final long serialVersionUID = 1L;

        public SpecException(String message) {
            super(message);
        }
    }
}
