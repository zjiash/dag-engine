package dag;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;

/**
 * Result of a finished execution: final status, per-node statuses and node outputs.
 */
public final class ExecutionResult {

    private final String executionId;
    private final Status status;
    private final Map<String, Status> nodeStatuses;
    private final Map<String, Object> outputs;
    private final String failedNodeId;
    private final Throwable failure;

    ExecutionResult(String executionId, Status status, Map<String, Status> nodeStatuses,
                    Map<String, Object> outputs, String failedNodeId, Throwable failure) {
        this.executionId = executionId;
        this.status = status;
        this.nodeStatuses = Collections.unmodifiableMap(new LinkedHashMap<>(nodeStatuses));
        this.outputs = Collections.unmodifiableMap(new LinkedHashMap<>(outputs));
        this.failedNodeId = failedNodeId;
        this.failure = failure;
    }

    /**
     * Unique identifier of the execution that produced this result; matches
     * {@link ExecutionHandle#executionId()}.
     */
    public String executionId() {
        return executionId;
    }

    public Status status() {
        return status;
    }

    /**
     * ID of the node whose failure triggered fail-fast, if the execution failed.
     */
    public Optional<String> failedNodeId() {
        return Optional.ofNullable(failedNodeId);
    }

    /**
     * Exception thrown by the first failed node, present when the execution failed.
     */
    public Optional<Throwable> failure() {
        return Optional.ofNullable(failure);
    }

    public Status nodeStatus(String nodeId) {
        Status nodeStatus = nodeStatuses.get(nodeId);
        if (nodeStatus == null) {
            throw new IllegalArgumentException("Unknown node: '" + nodeId + "'");
        }
        return nodeStatus;
    }

    public Map<String, Status> nodeStatuses() {
        return nodeStatuses;
    }

    /**
     * Reads the output of the node with the given ID, checking that it is of the requested type.
     */
    public <T> T output(String nodeId, Class<T> type) {
        if (type == null) {
            throw new NullPointerException("type must not be null");
        }
        if (!nodeStatuses.containsKey(nodeId)) {
            throw new IllegalArgumentException("Unknown node: '" + nodeId + "'");
        }
        if (!outputs.containsKey(nodeId)) {
            throw new IllegalStateException("Node '" + nodeId + "' has no output");
        }
        Object value = outputs.get(nodeId);
        if (value == null) {
            return null;
        }
        if (!type.isInstance(value)) {
            throw new ClassCastException("Output of node '" + nodeId + "' is "
                    + value.getClass().getName() + ", not " + type.getName());
        }
        return type.cast(value);
    }
}
