package dag;

/**
 * Lifecycle status of an execution and of each node within it.
 */
public enum Status {
    PENDING,
    RUNNING,
    SUCCEEDED,
    FAILED,
    CANCELLED
}
