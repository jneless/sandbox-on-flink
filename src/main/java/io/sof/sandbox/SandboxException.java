package io.sof.sandbox;

/** The sandbox could not be prepared or operated. Reported as ENV_ERROR, never as a job failure. */
public class SandboxException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public SandboxException(String message) {
        super(message);
    }
}
