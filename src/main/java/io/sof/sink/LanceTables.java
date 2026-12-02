package io.sof.sink;

import com.fasterxml.jackson.databind.JsonNode;
import io.sof.trial.TrialOutput;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.TimeStampMilliTZVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowReader;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.lance.Dataset;
import org.lance.WriteParams;
import org.lance.ipc.LanceScanner;
import org.lance.ipc.ScanOptions;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The three Lance tables a run writes, and how JSON payloads map onto them.
 *
 * <ul>
 *   <li>{@code trial_executions}: one row per execution of a trial, including the full ATIF document.
 *   <li>{@code trajectory_steps}: one row per ATIF step.
 *   <li>{@code trial_events}: phase changes, for progress monitoring.
 * </ul>
 *
 * A Lance table is a directory; the three tables live side by side under the sink path.
 */
public final class LanceTables {
    private LanceTables() {}

    public enum Type {
        STRING,
        INT,
        LONG,
        DOUBLE,
        TIMESTAMP
    }

    public static final class Column {
        final String name;
        final Type type;

        Column(String name, Type type) {
            this.name = name;
            this.type = type;
        }
    }

    public static final String EXECUTIONS = "trial_executions";
    public static final String STEPS = "trajectory_steps";
    public static final String EVENTS = "trial_events";

    public static final Map<String, List<Column>> TABLES = new LinkedHashMap<>();
    public static final Map<String, String> KIND_TO_TABLE =
            Map.of(TrialOutput.RESULT, EXECUTIONS, TrialOutput.STEP, STEPS, TrialOutput.EVENT, EVENTS);

    static {
        TABLES.put(
                EXECUTIONS,
                List.of(
                        col("run_id", Type.STRING),
                        col("trial_id", Type.STRING),
                        col("execution_id", Type.STRING),
                        col("task_id", Type.STRING),
                        col("agent_name", Type.STRING),
                        col("agent_version", Type.STRING),
                        col("model_name", Type.STRING),
                        col("attempt", Type.INT),
                        col("retries_used", Type.INT),
                        col("status", Type.STRING),
                        col("error_message", Type.STRING),
                        col("reward", Type.DOUBLE),
                        col("rewards_json", Type.STRING),
                        col("started_at", Type.TIMESTAMP),
                        col("finished_at", Type.TIMESTAMP),
                        col("agent_duration_ms", Type.LONG),
                        col("total_steps", Type.INT),
                        col("total_prompt_tokens", Type.LONG),
                        col("total_completion_tokens", Type.LONG),
                        col("total_cached_tokens", Type.LONG),
                        col("total_cost_usd", Type.DOUBLE),
                        col("atif_schema_version", Type.STRING),
                        col("atif_json", Type.STRING),
                        col("artifacts_uri", Type.STRING),
                        col("host", Type.STRING)));
        TABLES.put(
                STEPS,
                List.of(
                        col("run_id", Type.STRING),
                        col("trial_id", Type.STRING),
                        col("execution_id", Type.STRING),
                        col("task_id", Type.STRING),
                        col("agent_name", Type.STRING),
                        col("model_name", Type.STRING),
                        col("attempt", Type.INT),
                        col("step_id", Type.INT),
                        col("ts", Type.TIMESTAMP),
                        col("source", Type.STRING),
                        col("step_model_name", Type.STRING),
                        col("message", Type.STRING),
                        col("reasoning_content", Type.STRING),
                        col("tool_call_count", Type.INT),
                        col("tool_calls_json", Type.STRING),
                        col("observation_json", Type.STRING),
                        col("prompt_tokens", Type.LONG),
                        col("completion_tokens", Type.LONG),
                        col("cached_tokens", Type.LONG),
                        col("cost_usd", Type.DOUBLE)));
        TABLES.put(
                EVENTS,
                List.of(
                        col("run_id", Type.STRING),
                        col("trial_id", Type.STRING),
                        col("execution_id", Type.STRING),
                        col("ts", Type.TIMESTAMP),
                        col("phase", Type.STRING),
                        col("detail", Type.STRING)));
    }

    private static Column col(String name, Type type) {
        return new Column(name, type);
    }

    public static String tablePath(Path dir, String table) {
        return dir.resolve(table + ".lance").toString();
    }

    public static boolean exists(Path dir, String table) {
        return Files.isDirectory(Path.of(tablePath(dir, table), "_versions"));
    }

    public static Schema schema(String table) {
        List<Field> fields = new ArrayList<>();
        for (Column column : TABLES.get(table)) {
            fields.add(new Field(column.name, FieldType.nullable(arrowType(column.type)), null));
        }
        return new Schema(fields);
    }

    private static ArrowType arrowType(Type type) {
        switch (type) {
            case INT:
                return new ArrowType.Int(32, true);
            case LONG:
                return new ArrowType.Int(64, true);
            case DOUBLE:
                return new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE);
            case TIMESTAMP:
                return new ArrowType.Timestamp(TimeUnit.MILLISECOND, "UTC");
            default:
                return ArrowType.Utf8.INSTANCE;
        }
    }

    /** Creates every table that does not exist yet. Called once per run, before the job starts. */
    public static void createMissingTables(Path dir) {
        try {
            Files.createDirectories(dir);
        } catch (java.io.IOException e) {
            throw new IllegalStateException("Cannot create sink directory " + dir + ": " + e.getMessage(), e);
        }
        try (BufferAllocator allocator = new RootAllocator()) {
            for (String table : TABLES.keySet()) {
                if (!exists(dir, table)) {
                    Dataset.create(allocator, tablePath(dir, table), schema(table), new WriteParams.Builder().build())
                            .close();
                }
            }
        }
    }

    /** Fills an Arrow batch from JSON rows; missing or null fields become nulls. */
    public static void fill(VectorSchemaRoot root, String table, List<JsonNode> rows) {
        root.allocateNew();
        for (Column column : TABLES.get(table)) {
            FieldVector vector = root.getVector(column.name);
            for (int i = 0; i < rows.size(); i++) {
                JsonNode value = rows.get(i).get(column.name);
                if (value == null || value.isNull()) {
                    vector.setNull(i);
                    continue;
                }
                switch (column.type) {
                    case INT:
                        ((IntVector) vector).setSafe(i, value.asInt());
                        break;
                    case LONG:
                        ((BigIntVector) vector).setSafe(i, value.asLong());
                        break;
                    case DOUBLE:
                        ((Float8Vector) vector).setSafe(i, value.asDouble());
                        break;
                    case TIMESTAMP:
                        ((TimeStampMilliTZVector) vector).setSafe(i, value.asLong());
                        break;
                    default:
                        String text = value.isTextual() ? value.asText() : value.toString();
                        ((VarCharVector) vector).setSafe(i, text.getBytes(StandardCharsets.UTF_8));
                }
            }
        }
        root.setRowCount(rows.size());
    }

    public static long countRows(Path dir, String table) {
        if (!exists(dir, table)) {
            return 0;
        }
        try (BufferAllocator allocator = new RootAllocator();
                Dataset dataset = Dataset.open(tablePath(dir, table), allocator)) {
            return dataset.countRows();
        }
    }

    /** Reads the summary columns of trial_executions, optionally for one run, in a stable display order. */
    public static List<Map<String, Object>> readExecutions(Path dir, String runId) {
        List<String> columns =
                List.of(
                        "run_id", "trial_id", "execution_id", "task_id", "model_name", "attempt", "status", "reward",
                        "total_steps", "total_prompt_tokens", "total_completion_tokens", "finished_at");
        List<Map<String, Object>> rows = readTable(dir, EXECUTIONS, columns, runId);
        rows.sort(
                Comparator.comparing((Map<String, Object> r) -> String.valueOf(r.get("run_id")))
                        .thenComparing(r -> String.valueOf(r.get("task_id")))
                        .thenComparing(r -> String.valueOf(r.get("model_name")))
                        .thenComparing(r -> String.valueOf(r.get("attempt")))
                        .thenComparing(r -> String.valueOf(r.get("finished_at"))));
        return rows;
    }

    /** Reads rows of a table, optionally only some columns and only one run. Timestamps come back as epoch millis. */
    public static List<Map<String, Object>> readTable(Path dir, String table, List<String> columns, String runId) {
        List<Map<String, Object>> rows = new ArrayList<>();
        if (!exists(dir, table)) {
            return rows;
        }
        List<String> selected = new ArrayList<>();
        for (Column column : TABLES.get(table)) {
            if (columns == null || columns.contains(column.name)) {
                selected.add(column.name);
            }
        }
        ScanOptions.Builder options = new ScanOptions.Builder().columns(selected);
        if (runId != null) {
            options.filter("run_id = '" + runId.replace("'", "''") + "'");
        }
        try (BufferAllocator allocator = new RootAllocator();
                Dataset dataset = Dataset.open(tablePath(dir, table), allocator);
                LanceScanner scanner = dataset.newScan(options.build());
                ArrowReader reader = scanner.scanBatches()) {
            while (reader.loadNextBatch()) {
                VectorSchemaRoot root = reader.getVectorSchemaRoot();
                for (int i = 0; i < root.getRowCount(); i++) {
                    Map<String, Object> row = new LinkedHashMap<>();
                    for (String column : selected) {
                        Object value = root.getVector(column).getObject(i);
                        row.put(column, value instanceof org.apache.arrow.vector.util.Text ? value.toString() : value);
                    }
                    rows.add(row);
                }
            }
        } catch (Exception e) {
            throw new IllegalStateException("Cannot read " + tablePath(dir, table) + ": " + e.getMessage(), e);
        }
        return rows;
    }
}
