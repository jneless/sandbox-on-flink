package io.sof.source;

import io.sof.driver.TrialDriver;
import io.sof.trial.Json;
import io.sof.trial.TrialOutput;
import org.apache.flink.api.connector.source.ReaderOutput;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.core.io.InputStatus;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Runs trials on a TaskManager, one at a time per reader, so one slot holds one sandbox.
 *
 * <p>The trial runs on a worker thread and pushes records into a queue. The task thread drains the
 * queue in {@link #pollNext}. A trial stays "current" until its result record has been emitted
 * downstream, so a checkpoint either contains the split (the trial reruns after recovery) or the
 * complete output of the trial, never half of it without the split.
 */
public class TrialReader implements SourceReader<TrialOutput, TrialSplit> {
    private static final Logger LOG = LoggerFactory.getLogger(TrialReader.class);

    private final SourceReaderContext context;
    private final TrialDriver driver;
    private final ExecutorService worker;
    private final ConcurrentLinkedQueue<TrialOutput> queue = new ConcurrentLinkedQueue<>();

    private final Object lock = new Object();
    private CompletableFuture<Void> availability = new CompletableFuture<>();

    // Only touched by the task thread.
    private TrialSplit current;
    private boolean noMoreSplits;

    public TrialReader(SourceReaderContext context, TrialDriver driver) {
        this.context = context;
        this.driver = driver;
        this.worker =
                Executors.newSingleThreadExecutor(
                        r -> {
                            Thread t = new Thread(r, "trial-worker-" + context.getIndexOfSubtask());
                            t.setDaemon(true);
                            return t;
                        });
    }

    @Override
    public void start() {
        // A reader restored from a checkpoint already holds its split; it asks again when that trial is done.
        if (current == null) {
            context.sendSplitRequest();
        }
    }

    @Override
    public void addSplits(List<TrialSplit> splits) {
        if (splits.size() != 1 || current != null) {
            throw new IllegalStateException("A reader runs exactly one trial at a time, got " + splits.size());
        }
        current = splits.get(0);
        runTrial(current);
    }

    private void runTrial(TrialSplit split) {
        worker.submit(
                () -> {
                    AtomicBoolean resultEmitted = new AtomicBoolean();
                    try {
                        driver.run(
                                split,
                                record -> {
                                    if (TrialOutput.RESULT.equals(record.kind)) {
                                        resultEmitted.set(true);
                                    }
                                    queue.add(record);
                                    signalAvailable();
                                });
                    } catch (Throwable t) {
                        LOG.error("Trial driver failed for {}", split.spec.trialId, t);
                    } finally {
                        if (!resultEmitted.get()) {
                            // The driver contract is to always end with a result. Keep the reader alive if it did not.
                            queue.add(internalError(split));
                            signalAvailable();
                        }
                    }
                });
    }

    @Override
    public InputStatus pollNext(ReaderOutput<TrialOutput> output) {
        TrialOutput record = queue.poll();
        if (record != null) {
            output.collect(record);
            maybeInjectFault(record);
            if (TrialOutput.RESULT.equals(record.kind) && current != null && current.spec.trialId.equals(record.trialId)) {
                context.sendSourceEventToCoordinator(
                        new TrialFinishedEvent(current, record.executionId, record.status));
                current = null;
                context.sendSplitRequest();
            }
            return InputStatus.MORE_AVAILABLE;
        }
        if (noMoreSplits && current == null) {
            return InputStatus.END_OF_INPUT;
        }
        return InputStatus.NOTHING_AVAILABLE;
    }

    @Override
    public CompletableFuture<Void> isAvailable() {
        synchronized (lock) {
            if (!queue.isEmpty() || (noMoreSplits && current == null)) {
                return CompletableFuture.completedFuture(null);
            }
            if (availability.isDone()) {
                availability = new CompletableFuture<>();
            }
            // A record may have arrived between the check above and the reset.
            if (!queue.isEmpty()) {
                availability.complete(null);
            }
            return availability;
        }
    }

    private void signalAvailable() {
        synchronized (lock) {
            availability.complete(null);
        }
    }

    @Override
    public List<TrialSplit> snapshotState(long checkpointId) {
        return current == null ? Collections.emptyList() : List.of(current);
    }

    @Override
    public void notifyNoMoreSplits() {
        noMoreSplits = true;
        signalAvailable();
    }

    @Override
    public void close() {
        worker.shutdownNow();
        driver.close();
    }

    /**
     * PoC-only fault injection. With SOF_POC_FAIL_SUBTASK_ONCE=N in the environment, reader N throws
     * once while its agent is running. Used to observe how far one task failure spreads.
     */
    private static final AtomicBoolean FAULT_INJECTED = new AtomicBoolean();

    private void maybeInjectFault(TrialOutput record) {
        String target = System.getenv("SOF_POC_FAIL_SUBTASK_ONCE");
        if (target != null
                && target.equals(String.valueOf(context.getIndexOfSubtask()))
                && TrialOutput.EVENT.equals(record.kind)
                && record.json.contains("\"AGENT_RUNNING\"")
                && FAULT_INJECTED.compareAndSet(false, true)) {
            throw new RuntimeException("Injected failure in reader " + target + " (SOF_POC_FAIL_SUBTASK_ONCE)");
        }
    }

    private static TrialOutput internalError(TrialSplit split) {
        String json;
        try {
            json =
                    Json.MAPPER
                            .createObjectNode()
                            .put("run_id", split.spec.runId)
                            .put("trial_id", split.spec.trialId)
                            .put("execution_id", "unknown")
                            .put("task_id", split.spec.taskId)
                            .put("agent_name", split.spec.agentName)
                            .put("model_name", split.spec.model)
                            .put("attempt", split.spec.attempt)
                            .put("status", "INTERNAL_ERROR")
                            .put("error_message", "trial driver ended without a result")
                            .toString();
        } catch (RuntimeException e) {
            json = "{}";
        }
        return new TrialOutput(TrialOutput.RESULT, split.spec.trialId, "unknown", "INTERNAL_ERROR", json);
    }
}
