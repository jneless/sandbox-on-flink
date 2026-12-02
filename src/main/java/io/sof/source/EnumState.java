package io.sof.source;

import java.util.ArrayList;
import java.util.List;

/**
 * Checkpointed state of the enumerator: the trials not yet handed to a reader, and whether the run
 * has been declared complete. Trials that are running are part of the readers' checkpointed state.
 */
public class EnumState {
    public List<TrialSplit> pending = new ArrayList<>();
    public boolean done;

    public EnumState() {}

    public EnumState(List<TrialSplit> pending, boolean done) {
        this.pending = pending;
        this.done = done;
    }
}
