package io.sof.sink;

import com.fasterxml.jackson.databind.JsonNode;
import io.sof.trial.Json;
import io.sof.trial.TrialOutput;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.flink.api.connector.sink2.Committer;
import org.apache.flink.api.connector.sink2.CommitterInitContext;
import org.apache.flink.api.connector.sink2.CommittingSinkWriter;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.SupportsCommitter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.util.InstantiationUtil;
import org.lance.Dataset;
import org.lance.Fragment;
import org.lance.FragmentMetadata;
import org.lance.FragmentOperation;
import org.lance.WriteParams;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.Serializable;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Writes trial output to Lance tables with a two-phase commit tied to Flink checkpoints.
 *
 * <ul>
 *   <li>At each checkpoint the writer turns the buffered rows of every table into Lance fragments.
 *       Fragment files exist on disk at that point but are not part of any table version.
 *   <li>When the checkpoint completes, the committer appends those fragments to the table as one new
 *       version. Readers see either the whole batch or none of it.
 * </ul>
 */
public class LanceSink implements Sink<TrialOutput>, SupportsCommitter<LanceSink.Committable> {
    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(LanceSink.class);

    private final String dir;

    public LanceSink(String dir) {
        this.dir = dir;
    }

    /** Fragments written for one table during one checkpoint interval. */
    public static class Committable implements Serializable {
        private static final long serialVersionUID = 1L;
        final String table;
        final ArrayList<FragmentMetadata> fragments;
        final int rows;

        Committable(String table, List<FragmentMetadata> fragments, int rows) {
            this.table = table;
            this.fragments = new ArrayList<>(fragments);
            this.rows = rows;
        }
    }

    @Override
    public SinkWriter<TrialOutput> createWriter(WriterInitContext context) throws IOException {
        return new Writer(Path.of(dir));
    }

    @Override
    public Committer<Committable> createCommitter(CommitterInitContext context) {
        return new LanceCommitter(Path.of(dir));
    }

    @Override
    public SimpleVersionedSerializer<Committable> getCommittableSerializer() {
        return new SimpleVersionedSerializer<>() {
            @Override
            public int getVersion() {
                return 1;
            }

            @Override
            public byte[] serialize(Committable committable) throws IOException {
                return InstantiationUtil.serializeObject(committable);
            }

            @Override
            public Committable deserialize(int version, byte[] serialized) throws IOException {
                try {
                    return InstantiationUtil.deserializeObject(serialized, Committable.class.getClassLoader());
                } catch (ClassNotFoundException e) {
                    throw new IOException(e);
                }
            }
        };
    }

    private static class Writer implements CommittingSinkWriter<TrialOutput, Committable> {
        private final Path dir;
        private final BufferAllocator allocator = new RootAllocator();
        private final Map<String, List<JsonNode>> buffers = new LinkedHashMap<>();

        Writer(Path dir) {
            this.dir = dir;
            for (String table : LanceTables.TABLES.keySet()) {
                buffers.put(table, new ArrayList<>());
            }
        }

        @Override
        public void write(TrialOutput element, Context context) throws IOException {
            String table = LanceTables.KIND_TO_TABLE.get(element.kind);
            if (table != null) {
                buffers.get(table).add(Json.MAPPER.readTree(element.json));
            }
        }

        @Override
        public void flush(boolean endOfInput) {
            // Rows are written as fragments in prepareCommit().
        }

        @Override
        public Collection<Committable> prepareCommit() {
            List<Committable> committables = new ArrayList<>();
            for (Map.Entry<String, List<JsonNode>> buffer : buffers.entrySet()) {
                List<JsonNode> rows = buffer.getValue();
                if (rows.isEmpty()) {
                    continue;
                }
                String table = buffer.getKey();
                try (VectorSchemaRoot root = VectorSchemaRoot.create(LanceTables.schema(table), allocator)) {
                    LanceTables.fill(root, table, rows);
                    List<FragmentMetadata> fragments =
                            Fragment.create(
                                    LanceTables.tablePath(dir, table), allocator, root, new WriteParams.Builder().build());
                    committables.add(new Committable(table, fragments, rows.size()));
                }
                rows.clear();
            }
            return committables;
        }

        @Override
        public void close() {
            allocator.close();
        }
    }

    private static class LanceCommitter implements Committer<Committable> {
        private final Path dir;
        private final BufferAllocator allocator = new RootAllocator();

        LanceCommitter(Path dir) {
            this.dir = dir;
        }

        @Override
        public void commit(Collection<CommitRequest<Committable>> requests) {
            for (CommitRequest<Committable> request : requests) {
                Committable committable = request.getCommittable();
                String path = LanceTables.tablePath(dir, committable.table);
                long readVersion;
                try (Dataset dataset = Dataset.open(path, allocator)) {
                    readVersion = dataset.latestVersion();
                }
                try (Dataset committed =
                        Dataset.commit(
                                allocator,
                                path,
                                new FragmentOperation.Append(committable.fragments),
                                Optional.of(readVersion))) {
                    LOG.info(
                            "Committed {} rows to {} (version {})",
                            committable.rows, committable.table, committed.version());
                }
            }
        }

        @Override
        public void close() {
            allocator.close();
        }
    }
}
