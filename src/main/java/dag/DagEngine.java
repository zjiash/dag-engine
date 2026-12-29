package dag;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalInt;
import java.util.Set;
import java.util.UUID;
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

    /**
     * Executes {@code dag} asynchronously without a context; equivalent to
     * {@link #execute(Dag, Context)} with {@code context = null}.
     */
    public ExecutionHandle execute(Dag dag) {
        return execute(dag, null);
    }

    /**
     * Executes {@code dag} asynchronously with the given caller-supplied {@code context}.
     *
     * <p>{@code context} may be {@code null} and is never type-checked by the engine. Every node
     * of this execution (including fallbacks) shares the same context instance, and operator
     * methods read it through {@link Contexts#current()} or {@link Contexts#current(Class)}.
     */
    public ExecutionHandle execute(Dag dag, Context context) {
        Objects.requireNonNull(dag, "dag must not be null");
        Execution execution = new Execution(dag, executor, context);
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
        private final Context context;
        private final String executionId = UUID.randomUUID().toString();
        private final ExecutionHandle handle;
        private final Object lock = new Object();
        private final Map<String, Status> nodeStatuses = new LinkedHashMap<>();
        private final Map<String, Object> outputs = new LinkedHashMap<>();
        private final Set<String> fallbackNodes = new LinkedHashSet<>();
        private final Map<String, Node> nodesById = new LinkedHashMap<>();
        private final Map<String, List<Edge>> incomingEdges = new LinkedHashMap<>();
        private final Map<String, List<Edge>> outgoingEdges = new LinkedHashMap<>();
        private final Map<String, Integer> remainingPredecessors = new LinkedHashMap<>();
        private final Map<String, Thread> runningThreads = new LinkedHashMap<>();
        private final Deque<Node> ready = new ArrayDeque<>();
        private final Integer maxParallelism;

        private int running;
        private int succeededCount;
        private boolean terminal;
        private boolean dispatching;

        private Execution(Dag dag, ExecutorService executor, Context context) {
            this.dag = dag;
            this.executor = executor;
            this.context = context;
            this.handle = new ExecutionHandle(executionId, this::cancel);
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

        private void cancel() {
            Completion completion;
            synchronized (lock) {
                if (terminal) {
                    return;
                }
                completion = finishLocked(Status.CANCELLED, null, null);
            }
            publish(completion);
        }

        private void dispatch() {
            Completion completion = null;
            synchronized (lock) {
                if (dispatching) {
                    return;
                }
                dispatching = true;
                try {
                    while (!terminal) {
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
                            nodeStatuses.put(next.id(), Status.FAILED);
                            running--;
                            completion = finishLocked(Status.FAILED, next.id(), rejection);
                            break;
                        }
                    }
                } finally {
                    dispatching = false;
                }
            }
            if (completion != null) {
                publish(completion);
            }
        }

        private void runNode(Node node) {
            List<Object> args = new ArrayList<>();
            synchronized (lock) {
                if (terminal || nodeStatuses.get(node.id()) != Status.RUNNING) {
                    return;
                }
                runningThreads.put(node.id(), Thread.currentThread());
                for (Edge edge : incomingEdges.get(node.id())) {
                    args.add(outputs.get(edge.from().id()));
                }
            }
            Object output;
            boolean usedFallback = false;
            try {
                output = invokeWithContext(node, dag.executeMethod(node.id()), args);
            } catch (Throwable primaryFailure) {
                Method fallback = dag.fallbackMethod(node.id());
                if (fallback == null || !isActive(node)) {
                    nodeFailed(node, primaryFailure, false);
                    return;
                }
                usedFallback = true;
                try {
                    output = invokeWithContext(node, fallback, args);
                } catch (Throwable fallbackFailure) {
                    nodeFailed(node, fallbackFailure, true);
                    return;
                }
            }
            nodeSucceeded(node, output, usedFallback);
        }

        private boolean isActive(Node node) {
            synchronized (lock) {
                return !terminal && nodeStatuses.get(node.id()) == Status.RUNNING;
            }
        }

        private void nodeSucceeded(Node node, Object output, boolean usedFallback) {
            Completion completion = null;
            synchronized (lock) {
                if (terminal || nodeStatuses.get(node.id()) != Status.RUNNING) {
                    return;
                }
                nodeStatuses.put(node.id(), Status.SUCCEEDED);
                outputs.put(node.id(), output);
                if (usedFallback) {
                    fallbackNodes.add(node.id());
                }
                running--;
                succeededCount++;
                runningThreads.remove(node.id());
                for (Edge edge : outgoingEdges.get(node.id())) {
                    String successorId = edge.to().id();
                    int remaining = remainingPredecessors.merge(successorId, -1, Integer::sum);
                    if (remaining == 0) {
                        ready.add(nodesById.get(successorId));
                    }
                }
                if (succeededCount == nodesById.size()) {
                    completion = finishLocked(Status.SUCCEEDED, null, null);
                }
            }
            if (completion != null) {
                publish(completion);
            } else {
                dispatch();
            }
        }

        private void nodeFailed(Node node, Throwable failure, boolean usedFallback) {
            Completion completion;
            synchronized (lock) {
                if (terminal || nodeStatuses.get(node.id()) != Status.RUNNING) {
                    return;
                }
                nodeStatuses.put(node.id(), Status.FAILED);
                if (usedFallback) {
                    fallbackNodes.add(node.id());
                }
                running--;
                runningThreads.remove(node.id());
                completion = finishLocked(Status.FAILED, node.id(), failure);
            }
            publish(completion);
        }

        private Completion finishLocked(Status finalStatus, String failedNodeId, Throwable failure) {
            terminal = true;
            List<Thread> threadsToInterrupt = new ArrayList<>();
            for (Map.Entry<String, Status> entry : nodeStatuses.entrySet()) {
                Status nodeStatus = entry.getValue();
                if (nodeStatus == Status.PENDING
                        || (nodeStatus == Status.RUNNING && !entry.getKey().equals(failedNodeId))) {
                    entry.setValue(Status.CANCELLED);
                }
            }
            for (Map.Entry<String, Thread> entry : runningThreads.entrySet()) {
                Thread thread = entry.getValue();
                if (thread != null && !entry.getKey().equals(failedNodeId)) {
                    threadsToInterrupt.add(thread);
                }
            }
            runningThreads.clear();
            ready.clear();
            ExecutionResult result = new ExecutionResult(
                    executionId, finalStatus, nodeStatuses, outputs, fallbackNodes,
                    failedNodeId, failure);
            return new Completion(finalStatus, result, threadsToInterrupt);
        }

        private void publish(Completion completion) {
            for (Thread thread : completion.threadsToInterrupt) {
                if (thread != Thread.currentThread()) {
                    thread.interrupt();
                }
            }
            handle.setStatus(completion.status);
            handle.future().complete(completion.result);
        }

        private Object invokeWithContext(Node node, Method method, List<Object> args)
                throws Throwable {
            Context previous = Contexts.swap(context);
            try {
                return invoke(node, method, args);
            } finally {
                Contexts.restore(previous);
            }
        }

        private Object invoke(Node node, Method method, List<Object> args) throws Throwable {
            try {
                return method.invoke(node.operator(), args.toArray());
            } catch (IllegalAccessException e) {
                throw new IllegalStateException("Cannot access method '" + method.getName()
                        + "' for node '" + node.id() + "'", e);
            } catch (InvocationTargetException e) {
                throw e.getCause();
            }
        }

        private static final class Completion {
            private final Status status;
            private final ExecutionResult result;
            private final List<Thread> threadsToInterrupt;

            private Completion(Status status, ExecutionResult result, List<Thread> threadsToInterrupt) {
                this.status = status;
                this.result = result;
                this.threadsToInterrupt = threadsToInterrupt;
            }
        }
    }
}
