package io.sof.driver;

import io.sof.source.TrialSplit;
import io.sof.trial.TrialOutput;

import java.util.function.Consumer;

/**
 * Runs one trial end to end inside a slot. Platform-side extension point.
 *
 * <p>Contract: {@link #run} never throws for anything that goes wrong inside the trial. It reports
 * the outcome as data, and the last record it emits is always the trial result.
 */
public interface TrialDriver {

    void run(TrialSplit split, Consumer<TrialOutput> out);

    /** Called when the reader shuts down; must release the sandbox of a trial that is still running. */
    void close();
}
