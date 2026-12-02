package io.sof.source;

import org.apache.flink.api.connector.source.SourceEvent;

/**
 * Sent by a reader when a trial reaches a terminal status. It carries the split itself, so the
 * enumerator can re-queue it for a retry without tracking which trials are running.
 */
public class TrialFinishedEvent implements SourceEvent {
    private static final long serialVersionUID = 1L;

    public final TrialSplit split;
    public final String executionId;
    public final String status;

    public TrialFinishedEvent(TrialSplit split, String executionId, String status) {
        this.split = split;
        this.executionId = executionId;
        this.status = status;
    }
}
