package io.sof.source;

import io.sof.trial.TrialSpec;
import org.apache.flink.api.connector.source.SourceSplit;

import java.io.Serializable;

/** One trial as a source split. "Reading" the split means running the trial. */
public class TrialSplit implements SourceSplit, Serializable {
    private static final long serialVersionUID = 1L;

    public TrialSpec spec;
    /** Application-level retries already consumed. */
    public int retriesUsed;

    public TrialSplit() {}

    public TrialSplit(TrialSpec spec, int retriesUsed) {
        this.spec = spec;
        this.retriesUsed = retriesUsed;
    }

    @Override
    public String splitId() {
        return spec.trialId;
    }
}
