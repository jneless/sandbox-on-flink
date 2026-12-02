package io.sof.source;

import org.apache.flink.api.connector.source.SourceEvent;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * The trial scheduler. It runs on the JobManager.
 *
 * <ul>
 *   <li>Pull-based: a reader gets a trial only when it asks for one, so long and short trials do
 *       not pile up behind each other on a fixed partition.
 *   <li>Retries: a reader reports each terminal status; retryable ones go back into the queue.
 *   <li>Completion: the run is over when the queue is empty and every reader is idle. The
 *       enumerator does not track running trials; those live in the readers' checkpointed state.
 * </ul>
 */
public class TrialEnumerator implements SplitEnumerator<TrialSplit, EnumState> {
    private static final Logger LOG = LoggerFactory.getLogger(TrialEnumerator.class);

    private final SplitEnumeratorContext<TrialSplit> context;
    private final ArrayDeque<TrialSplit> pending;
    private final int maxRetries;
    private final Set<String> retryOn;

    /** Readers that asked for a trial and have not been given one yet. */
    private final Set<Integer> idleReaders = new LinkedHashSet<>();

    private boolean done;
    private int finished;
    private int retried;

    public TrialEnumerator(
            SplitEnumeratorContext<TrialSplit> context, EnumState state, int maxRetries, List<String> retryOn) {
        this.context = context;
        this.pending = new ArrayDeque<>(state.pending);
        this.done = state.done;
        this.maxRetries = maxRetries;
        this.retryOn = new HashSet<>(retryOn);
    }

    @Override
    public void start() {
        LOG.info("Trial scheduler started: {} trials queued, max retries {}", pending.size(), maxRetries);
    }

    @Override
    public void handleSplitRequest(int subtaskId, @Nullable String requesterHostname) {
        if (done) {
            context.signalNoMoreSplits(subtaskId);
            return;
        }
        idleReaders.add(subtaskId);
        dispatch();
    }

    @Override
    public void handleSourceEvent(int subtaskId, SourceEvent sourceEvent) {
        if (!(sourceEvent instanceof TrialFinishedEvent)) {
            return;
        }
        TrialFinishedEvent event = (TrialFinishedEvent) sourceEvent;
        TrialSplit split = event.split;
        if (retryOn.contains(event.status) && split.retriesUsed < maxRetries) {
            pending.addLast(new TrialSplit(split.spec, split.retriesUsed + 1));
            retried++;
            LOG.info(
                    "Trial {} ended with {} (execution {}); retry {}/{} queued",
                    split.spec.trialId, event.status, event.executionId, split.retriesUsed + 1, maxRetries);
        } else {
            finished++;
            LOG.info(
                    "Trial {} finished with {} (execution {}); {} finished, {} queued",
                    split.spec.trialId, event.status, event.executionId, finished, pending.size());
        }
        // The reader follows this event with a split request, which triggers dispatch().
    }

    @Override
    public void addSplitsBack(List<TrialSplit> splits, int subtaskId) {
        // The reader failed. Whatever it was given since the last checkpoint goes to the front of the queue.
        idleReaders.remove(subtaskId);
        for (int i = splits.size() - 1; i >= 0; i--) {
            pending.addFirst(splits.get(i));
        }
        if (!splits.isEmpty()) {
            LOG.info("Reader {} failed; {} trial(s) returned to the queue", subtaskId, splits.size());
        }
        dispatch();
    }

    @Override
    public void addReader(int subtaskId) {
        // Readers ask for work explicitly; nothing to do on registration.
    }

    @Override
    public EnumState snapshotState(long checkpointId) {
        return new EnumState(new ArrayList<>(pending), done);
    }

    @Override
    public void close() {}

    private void dispatch() {
        Iterator<Integer> readers = idleReaders.iterator();
        while (readers.hasNext() && !pending.isEmpty()) {
            int reader = readers.next();
            readers.remove();
            if (!context.registeredReaders().containsKey(reader)) {
                continue;
            }
            TrialSplit split = pending.pollFirst();
            context.assignSplit(split, reader);
            LOG.info("Trial {} assigned to reader {}", split.spec.trialId, reader);
        }
        if (pending.isEmpty() && idleReaders.size() == context.currentParallelism()) {
            done = true;
            LOG.info("All trials done: {} finished, {} retries", finished, retried);
            for (int reader : idleReaders) {
                context.signalNoMoreSplits(reader);
            }
            idleReaders.clear();
        }
    }
}
