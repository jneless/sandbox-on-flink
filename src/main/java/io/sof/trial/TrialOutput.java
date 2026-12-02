package io.sof.trial;

/**
 * The record type flowing from the trial source to the sink. It is an envelope: {@code kind} says
 * which table the JSON payload belongs to. All fields are strings so Flink serializes it as a POJO.
 */
public class TrialOutput {
    public static final String EVENT = "event";
    public static final String STEP = "step";
    public static final String RESULT = "result";

    public String kind;
    public String trialId;
    public String executionId;
    /** Terminal status; set only on {@link #RESULT} records. */
    public String status;
    public String json;

    public TrialOutput() {}

    public TrialOutput(String kind, String trialId, String executionId, String status, String json) {
        this.kind = kind;
        this.trialId = trialId;
        this.executionId = executionId;
        this.status = status;
        this.json = json;
    }
}
