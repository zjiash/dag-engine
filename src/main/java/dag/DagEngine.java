package dag;

import java.lang.reflect.InvocationTargetException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Executes {@link Dag} definitions asynchronously on a worker pool.
 */
public final class DagEngine {

    private final ExecutorService executor;

    private DagEngine(ExecutorService executor) {
        this.executor = executor;
    }

    public static Builder builder() {
        return new Builder();
    }

    public ExecutionHandle execute(Dag dag) {
        Objects.requireNonNull(dag, "dag must not be null");
        Execution execution = new Execution(dag);
        executor.execute(execution::run);
        return execution.handle();
    }

    public static final class Builder {
        private Builder() {
        }

        public DagEngine build() {
            AtomicInteger threadCount = new AtomicInteger();
            ExecutorService executor = Executors.newFixedThreadPool(
                    Math.max(1, Runtime.getRuntime().availableProcessors()),
                    runnable -> {
                        Thread thread = new Thread(runnable, "dag-engine-" + threadCount.incrementAndGet());
                        thread.setDaemon(true);
                        return thread;
                    });
            return new DagEngine(executor);
        }
    }

    private static final class Execution {

        private final Dag dag;
        private final ExecutionHandle handle = new ExecutionHandle();
        private final Map<String, Status> nodeStatuses = new LinkedHashMap<>();
        private final Map<String, Object> outputs = new LinkedHashMap<>();

        private Execution(Dag dag) {
            this.dag = dag;
            for (Node node : dag.nodes()) {
                nodeStatuses.put(node.id(), Status.PENDING);
            }
        }

        private ExecutionHandle handle() {
            return handle;
        }

        private void run() {
            handle.setStatus(Status.RUNNING);
            try {
                for (Node node : dag.topologicalOrder()) {
                    nodeStatuses.put(node.id(), Status.RUNNING);
                    Object output = invoke(node);
                    outputs.put(node.id(), output);
                    nodeStatuses.put(node.id(), Status.SUCCEEDED);
                }
                ExecutionResult result = new ExecutionResult(Status.SUCCEEDED, nodeStatuses, outputs);
                handle.setStatus(Status.SUCCEEDED);
                handle.future().complete(result);
            } catch (Throwable failure) {
                handle.future().completeExceptionally(failure);
            }
        }

        private Object invoke(Node node) {
            List<Object> args = new ArrayList<>();
            for (Edge edge : dag.incomingEdges(node.id())) {
                args.add(outputs.get(edge.from().id()));
            }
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
