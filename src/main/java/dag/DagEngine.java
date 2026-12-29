package dag;

import java.lang.reflect.InvocationTargetException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalInt;
import java.util.UUID;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Executes {@link Dag} definitions asynchronously on a worker pool.
 *
 * <p>When built without an explicit {@link ExecutorService}, the engine owns a bounded pool sized
 * to the number of available processors. {@link #close()} shuts down only an engine-owned pool; an
 * executor supplied by the caller is left untouched.
 */
public final class DagEngine implements AutoCloseable {

    private final ExecutorService executor;
    private final boolean ownsExecutor;

    private DagEngine(ExecutorService executor, boolean ownsExecutor) {
        this.executor = executor;
        this.ownsExecutor = ownsExecutor;
    }

    /**
     * Shuts down the engine's self-created executor, if any. An executor provided by the caller is
     * not shut down.
     */
    @Override
    public void close() {
        if (ownsExecutor) {
            executor.shutdown();
        }
    }

    public static Builder builder() {
        return new Builder();
    }

    public ExecutionHandle execute(Dag dag) {
        Objects.requireNonNull(dag, "dag must not be null");
        Execution execution = new Execution(dag, executor);
        return execution.start();
    }

    public static final class Builder {
        private ExecutorService executor;

        private Builder() {
        }

        public Builder executor(ExecutorService executor) {
            this.executor = Objects.requireNonNull(executor, "executor must not be null");
            return this;
        }

        public DagEngine build() {
            if (executor != null) {
                return new DagEngine(executor, false);
            }
            return new DagEngine(defaultExecutor(), true);
        }

        private static ExecutorService defaultExecutor() {
            AtomicInteger threadCount = new AtomicInteger();
            return Executors.newFixedThreadPool(
                    Math.max(1, Runtime.getRuntime().availableProcessors()),
                    runnable -> {
                        Thread thread = new Thread(runnable, "dag-engine-" + threadCount.incrementAndGet());
                        thread.setDaemon(true);
                        return thread;
                    });
        }
    }

    private static final class Execution {

        private final Dag dag;
        private final ExecutorService executor;
        private final String executionId = UUID.randomUUID().toString();
        private final ExecutionHandle handle = new ExecutionHandle(executionId);
        private final Object lock = new Object();
        private final Map<String, Status> nodeStatuses = new LinkedHashMap<>();
        private final Map<String, Object> outputs = new LinkedHashMap<>();
        private final Map<String, Node> nodesById = new LinkedHashMap<>();
        private final Map<String, List<Edge>> incomingEdges = new LinkedHashMap<>();
        private final Map<String, List<Edge>> outgoingEdges = new LinkedHashMap<>();
        private final Map<String, Integer> remainingPredecessors = new LinkedHashMap<>();
        private final Deque<Node> ready = new ArrayDeque<>();
        private final Integer maxParallelism;

        private int running;
        private int succeededCount;
        private boolean failed;
        private boolean dispatching;

        private Execution(Dag dag, ExecutorService executor) {
            this.dag = dag;
            this.executor = executor;
            OptionalInt limit = dag.maxParallelism();
            this.maxParallelism = limit.isPresent() ? limit.getAsInt() : null;

            for (Node node : dag.nodes()) {
                nodesById.put(node.id(), node);
                nodeStatuses.put(node.id(), Status.PENDING);
                incomingEdges.put(node.id(), new ArrayList<>());
                outgoingEdges.put(node.id(), new ArrayList<>());
                remainingPredecessors.put(node.id(), 0);
            }
            for (Edge edge : dag.edges()) {
                String fromId = edge.from().id();
                String toId = edge.to().id();
                outgoingEdges.get(fromId).add(edge);
                incomingEdges.get(toId).add(edge);
                remainingPredecessors.merge(toId, 1, Integer::sum);
            }
            for (Node node : dag.nodes()) {
                if (remainingPredecessors.get(node.id()) == 0) {
                    ready.add(node);
                }
            }
        }

        private ExecutionHandle start() {
            handle.setStatus(Status.RUNNING);
            dispatch();
            return handle;
        }

        private void dispatch() {
            synchronized (lock) {
                if (dispatching) {
                    return;
                }
                dispatching = true;
                try {
                    while (!failed) {
                        if (maxParallelism != null && running >= maxParallelism) {
                            break;
                        }
                        Node next = ready.poll();
                        if (next == null) {
                            break;
                        }
                        nodeStatuses.put(next.id(), Status.RUNNING);
                        running++;
                        try {
                            executor.execute(() -> runNode(next));
                        } catch (RuntimeException rejection) {
                            nodeFailed(next, rejection);
                        }
                    }
                } finally {
                    dispatching = false;
                }
            }
        }

        private void runNode(Node node) {
            List<Object> args = new ArrayList<>();
            synchronized (lock) {
                if (failed) {
                    return;
                }
                for (Edge edge : incomingEdges.get(node.id())) {
                    args.add(outputs.get(edge.from().id()));
                }
            }
            Object output;
            try {
                output = invoke(node, args);
            } catch (Throwable failure) {
                nodeFailed(node, failure);
                return;
            }
            nodeSucceeded(node, output);
        }

        private void nodeSucceeded(Node node, Object output) {
            ExecutionResult completed = null;
            synchronized (lock) {
                if (failed) {
                    return;
                }
                nodeStatuses.put(node.id(), Status.SUCCEEDED);
                outputs.put(node.id(), output);
                running--;
                succeededCount++;
                for (Edge edge : outgoingEdges.get(node.id())) {
                    String successorId = edge.to().id();
                    int remaining = remainingPredecessors.merge(successorId, -1, Integer::sum);
                    if (remaining == 0) {
                        ready.add(nodesById.get(successorId));
                    }
                }
                if (succeededCount == nodesById.size()) {
                    completed = new ExecutionResult(
                            executionId, Status.SUCCEEDED, nodeStatuses, outputs);
                }
            }
            if (completed != null) {
                handle.setStatus(Status.SUCCEEDED);
                handle.future().complete(completed);
            } else {
                dispatch();
            }
        }

        private void nodeFailed(Node node, Throwable failure) {
            boolean firstFailure;
            synchronized (lock) {
                firstFailure = !failed;
                failed = true;
            }
            if (firstFailure) {
                handle.future().completeExceptionally(failure);
            }
        }

        private Object invoke(Node node, List<Object> args) {
            try {
                return dag.executeMethod(node.id()).invoke(node.operator(), args.toArray());
            } catch (IllegalAccessException e) {
                throw new IllegalStateException(
                        "Cannot access @OpExecute method for node '" + node.id() + "'", e);
            } catch (InvocationTargetException e) {
                Throwable cause = e.getCause();
                if (cause instanceof RuntimeException runtime) {
                    throw runtime;
                }
                if (cause instanceof Error error) {
                    throw error;
                }
                throw new CompletionException(cause);
            }
        }
    }
}
