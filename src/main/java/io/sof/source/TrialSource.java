package io.sof.source;

import io.sof.driver.NativeTrialDriver;
import io.sof.spec.PlatformConfig;
import io.sof.trial.TrialOutput;
import io.sof.trial.TrialSpec;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.core.io.SimpleVersionedSerializer;

import java.util.ArrayList;
import java.util.List;

/**
 * A bounded source whose splits are trials. The enumerator on the JobManager is the scheduler; each
 * reader on a TaskManager runs one trial at a time in a sandbox and emits its events, trajectory
 * steps and result.
 */
public class TrialSource implements Source<TrialOutput, TrialSplit, EnumState> {
    private static final long serialVersionUID = 1L;

    private final ArrayList<TrialSpec> trials;
    private final PlatformConfig platform;
    private final String artifactsDir;
    private final int maxRetries;
    private final ArrayList<String> retryOn;

    public TrialSource(
            List<TrialSpec> trials, PlatformConfig platform, String artifactsDir, int maxRetries, List<String> retryOn) {
        this.trials = new ArrayList<>(trials);
        this.platform = platform;
        this.artifactsDir = artifactsDir;
        this.maxRetries = maxRetries;
        this.retryOn = new ArrayList<>(retryOn);
    }

    @Override
    public Boundedness getBoundedness() {
        return Boundedness.BOUNDED;
    }

    @Override
    public SplitEnumerator<TrialSplit, EnumState> createEnumerator(SplitEnumeratorContext<TrialSplit> context) {
        List<TrialSplit> pending = new ArrayList<>();
        for (TrialSpec spec : trials) {
            pending.add(new TrialSplit(spec, 0));
        }
        return new TrialEnumerator(context, new EnumState(pending, false), maxRetries, retryOn);
    }

    @Override
    public SplitEnumerator<TrialSplit, EnumState> restoreEnumerator(
            SplitEnumeratorContext<TrialSplit> context, EnumState checkpoint) {
        return new TrialEnumerator(context, checkpoint, maxRetries, retryOn);
    }

    @Override
    public SimpleVersionedSerializer<TrialSplit> getSplitSerializer() {
        return new JsonSerializer<>(TrialSplit.class);
    }

    @Override
    public SimpleVersionedSerializer<EnumState> getEnumeratorCheckpointSerializer() {
        return new JsonSerializer<>(EnumState.class);
    }

    @Override
    public SourceReader<TrialOutput, TrialSplit> createReader(SourceReaderContext context) {
        return new TrialReader(context, new NativeTrialDriver(platform, artifactsDir));
    }
}
