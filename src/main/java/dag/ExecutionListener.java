package dag;

/**
 * Synchronous lifecycle callbacks for executions run by a {@link DagEngine}.
 *
 * <p>Listeners are registered on {@link DagEngine.Builder} and notified for every execution started
 * by that engine. Within one execution, callbacks are invoked synchronously, in registration order,
 * and in the order in which the corresponding events occur: {@link #workflowStarted} first,
 * {@link #workflowFinished} last, and {@link #nodeStarted} before the node's terminal event
 * ({@link #nodeSucceeded}, {@link #nodeFailed} or {@link #nodeCancelled}).
 *
 * <p>All methods have empty default implementations so a listener may override only the events it
 * cares about. An exception thrown by a listener is isolated: it does not affect the execution
 * result and does not prevent other listeners from receiving the same event.
 *
 * <p>Callbacks for a single execution are serialized, but callbacks for different executions of
 * the same engine may run concurrently; listeners shared across executions should be thread-safe.
 */
public interface ExecutionListener {

    /**
     * Called when an execution starts, before any node starts.
     */
    default void workflowStarted(String executionId) {
    }

    /**
     * Called when a node begins running.
     */
    default void nodeStarted(String executionId, String nodeId) {
    }

    /**
     * Called when a node succeeds, with the output it produced (which may be {@code null}).
     */
    default void nodeSucceeded(String executionId, String nodeId, Object output) {
    }

    /**
     * Called when a node fails after its main logic and fallback (if configured) have failed.
     */
    default void nodeFailed(String executionId, String nodeId, Throwable failure) {
    }

    /**
     * Called when a node is cancelled by fail-fast or by {@link ExecutionHandle#cancel()}.
     */
    default void nodeCancelled(String executionId, String nodeId) {
    }

    /**
     * Called when a node's main logic has failed or timed out and its {@link OpFallback} is about
     * to run. {@code cause} is the failure that triggered the fallback (a
     * {@link java.util.concurrent.TimeoutException} for a timeout).
     */
    default void nodeFallbackStarted(String executionId, String nodeId, Throwable cause) {
    }

    /**
     * Called when an execution reaches a terminal status, after all node events.
     */
    default void workflowFinished(String executionId, ExecutionResult result) {
    }
}
