package dag;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.time.Duration;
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
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

/**
 * Executes {@link Dag} definitions asynchronously on a worker pool.
 *
 * <p>When built without an explicit {@link ExecutorService}, the engine owns a bounded pool sized
 * to the number of available processors, backed by a bounded task queue of
 * {@value #DEFAULT_TASK_QUEUE_CAPACITY} entries. A submission rejected by a saturated executor
 * fails the node and triggers fail-fast. {@link #close()} shuts down only an engine-owned pool; an
 * executor supplied by the caller is left untouched.
 */
public final class DagEngine implements AutoCloseable {

    static final int DEFAULT_TASK_QUEUE_CAPACITY = 1024;

    private final ExecutorService executor;
    private final boolean ownsExecutor;
    private final ScheduledExecutorService timeoutScheduler;
    private final List<ExecutionListener> listeners;

    private DagEngine(ExecutorService executor, boolean ownsExecutor,
                      List<ExecutionListener> listeners) {
        this.executor = executor;
        this.ownsExecutor = ownsExecutor;
        this.timeoutScheduler = createTimeoutScheduler();
        this.listeners = listeners;
    }

    /**
     * Shuts down the engine's self-created executor, if any. An executor provided by the caller is
     * not shut down.
     */
    @Override
    public void close() {
        timeoutScheduler.shutdownNow();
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
        Execution execution = new Execution(dag, executor, timeoutScheduler, context, listeners);
        return execution.start();
    }

    public static final class Builder {
        private ExecutorService executor;
        private final List<ExecutionListener> listeners = new ArrayList<>();

        private Builder() {
        }

        public Builder executor(ExecutorService executor) {
            this.executor = Objects.requireNonNull(executor, "executor must not be null");
            return this;
        }

        /**
         * Registers an engine-level {@link ExecutionListener}. May be called multiple times to
         * register several listeners; they are notified in registration order.
         */
        public Builder listener(ExecutionListener listener) {
            listeners.add(Objects.requireNonNull(listener, "listener must not be null"));
            return this;
        }

        /**
         * Registers several engine-level {@link ExecutionListener}s, notified in the given order.
         */
        public Builder listeners(ExecutionListener... listeners) {
            Objects.requireNonNull(listeners, "listeners must not be null");
            for (ExecutionListener listener : listeners) {
                listener(listener);
            }
            return this;
        }

        public DagEngine build() {
            List<ExecutionListener> snapshot = List.copyOf(listeners);
            if (executor != null) {
                return new DagEngine(executor, false, snapshot);
            }
            return new DagEngine(defaultExecutor(), true, snapshot);
        }

        private static ExecutorService defaultExecutor() {
            int threads = Math.max(1, Runtime.getRuntime().availableProcessors());
            AtomicInteger threadCount = new AtomicInteger();
            return new ThreadPoolExecutor(
                    threads,
                    threads,
                    0L,
                    TimeUnit.MILLISECONDS,
                    new LinkedBlockingQueue<>(DEFAULT_TASK_QUEUE_CAPACITY),
                    runnable -> {
                        Thread thread = new Thread(runnable, "dag-engine-" + threadCount.incrementAndGet());
                        thread.setDaemon(true);
                        return thread;
                    },
                    new ThreadPoolExecutor.AbortPolicy());
        }
    }

    private static ScheduledExecutorService createTimeoutScheduler() {
        ScheduledThreadPoolExecutor scheduler = new ScheduledThreadPoolExecutor(1, runnable -> {
            Thread thread = new Thread(runnable, "dag-engine-timeout");
            thread.setDaemon(true);
            return thread;
        });
        scheduler.setRemoveOnCancelPolicy(true);
        return scheduler;
    }

    private static final class Execution {

        private final Dag dag;
        private final ExecutorService executor;
        private final Context context;
        private final ScheduledExecutorService timeoutScheduler;
        private final List<ExecutionListener> listeners;
        private final String executionId = UUID.randomUUID().toString();
        private final ExecutionHandle handle;
        private final Object lock = new Object();
        private final Object eventMonitor = new Object();
        private final Deque<QueuedEvent> eventQueue = new ArrayDeque<>();
        private long lastEnqueuedSeq;
        private long deliveredSeq;
        private boolean draining;
        private Thread drainingThread;
        private final Map<String, Status> nodeStatuses = new LinkedHashMap<>();
        private final Map<String, Object> outputs = new LinkedHashMap<>();
        private final Set<String> fallbackNodes = new LinkedHashSet<>();
        private final Map<String, Node> nodesById = new LinkedHashMap<>();
        private final Map<String, List<Edge>> incomingEdges = new LinkedHashMap<>();
        private final Map<String, List<Edge>> outgoingEdges = new LinkedHashMap<>();
        private final Map<String, Integer> remainingPredecessors = new LinkedHashMap<>();
        private final Map<String, Attempt> currentAttempts = new LinkedHashMap<>();
        private final Deque<Node> ready = new ArrayDeque<>();
        private final Integer maxParallelism;

        private int running;
        private int succeededCount;
        private boolean terminal;
        private boolean dispatching;

        private Execution(Dag dag, ExecutorService executor,
                          ScheduledExecutorService timeoutScheduler, Context context,
                          List<ExecutionListener> listeners) {
            this.dag = dag;
            this.executor = executor;
            this.timeoutScheduler = timeoutScheduler;
            this.context = context;
            this.listeners = listeners;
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
            synchronized (lock) {
                enqueueEventLocked(listener -> listener.workflowStarted(executionId));
            }
            flushEvents();
            dispatch();
            return handle;
        }

        /**
         * Queues a listener notification in event order. Callers that perform state transitions
         * must call this while holding {@link #lock} so the queue order matches transition order.
         */
        private void enqueueEventLocked(Consumer<ExecutionListener> callback) {
            synchronized (eventMonitor) {
                lastEnqueuedSeq++;
                eventQueue.addLast(new QueuedEvent(lastEnqueuedSeq, callback));
            }
        }

        /**
         * Synchronously delivers every event queued so far, in queue order, to all listeners.
         * Callbacks run outside {@link #lock} and outside {@link #eventMonitor}; listener
         * exceptions are caught per listener so they cannot affect execution or other listeners.
         * Concurrent callers cooperate through a single drainer so callbacks are serialized.
         */
        private void flushEvents() {
            long target;
            synchronized (eventMonitor) {
                target = lastEnqueuedSeq;
            }
            boolean ownsDrain = false;
            boolean interrupted = false;
            try {
                while (true) {
                    QueuedEvent event;
                    synchronized (eventMonitor) {
                        if (deliveredSeq >= target) {
                            return;
                        }
                        if (draining && drainingThread != Thread.currentThread()) {
                            try {
                                eventMonitor.wait();
                            } catch (InterruptedException e) {
                                interrupted = true;
                            }
                            continue;
                        }
                        if (!draining) {
                            draining = true;
                            drainingThread = Thread.currentThread();
                            ownsDrain = true;
                        }
                        event = eventQueue.pollFirst();
                        if (event == null) {
                            return;
                        }
                    }
                    deliver(event);
                    synchronized (eventMonitor) {
                        if (event.seq > deliveredSeq) {
                            deliveredSeq = event.seq;
                        }
                        eventMonitor.notifyAll();
                    }
                }
            } finally {
                if (ownsDrain) {
                    synchronized (eventMonitor) {
                        draining = false;
                        drainingThread = null;
                        eventMonitor.notifyAll();
                    }
                }
                if (interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
        }

        private void deliver(QueuedEvent event) {
            for (ExecutionListener listener : listeners) {
                try {
                    event.callback.accept(listener);
                } catch (Throwable ignored) {
                    // Listener failures are isolated from execution and from other listeners.
                }
            }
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
                        enqueueEventLocked(listener -> listener.nodeStarted(executionId, next.id()));
                        try {
                            submitAttemptLocked(next, false, argumentsForLocked(next));
                        } catch (RuntimeException rejection) {
                            completion = nodeFailedLocked(next, rejection, false);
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

        private List<Object> argumentsForLocked(Node node) {
            List<Object> args = new ArrayList<>();
            for (Edge edge : incomingEdges.get(node.id())) {
                args.add(outputs.get(edge.from().id()));
            }
            return args;
        }

        private void submitAttemptLocked(Node node, boolean fallback, List<Object> args) {
            Method method = fallback ? dag.fallbackMethod(node.id()) : dag.executeMethod(node.id());
            Attempt attempt = new Attempt(node, method, args, fallback);
            currentAttempts.put(node.id(), attempt);
            if (fallback) {
                fallbackNodes.add(node.id());
            }
            try {
                executor.execute(() -> runAttempt(attempt));
            } catch (RuntimeException rejection) {
                currentAttempts.remove(node.id());
                throw rejection;
            }
        }

        private void runAttempt(Attempt attempt) {
            Node node = attempt.node;
            synchronized (lock) {
                if (isStaleLocked(attempt)) {
                    return;
                }
                attempt.thread = Thread.currentThread();
                if (attempt.timeout != null) {
                    attempt.timer = timeoutScheduler.schedule(() -> onAttemptTimeout(attempt),
                            attempt.timeout.toNanos(), TimeUnit.NANOSECONDS);
                }
            }
            // Deliver events queued before this attempt (nodeStarted in particular) before the
            // node logic runs, then make sure the attempt was not cancelled or timed out meanwhile.
            flushEvents();
            synchronized (lock) {
                if (isStaleLocked(attempt)) {
                    Thread.interrupted();
                    return;
                }
            }
            Object output = null;
            Throwable failure = null;
            try {
                output = invokeWithContext(node, attempt.method, attempt.args);
            } catch (Throwable thrown) {
                failure = thrown;
            } finally {
                Thread.interrupted();
            }
            if (failure == null) {
                onAttemptCompleted(attempt, output);
            } else {
                onAttemptFailed(attempt, failure);
            }
        }

        private void onAttemptCompleted(Attempt attempt, Object output) {
            Completion completion = null;
            synchronized (lock) {
                if (isStaleLocked(attempt)) {
                    cancelTimer(attempt);
                    return;
                }
                cancelTimer(attempt);
                Node node = attempt.node;
                currentAttempts.remove(node.id());
                nodeStatuses.put(node.id(), Status.SUCCEEDED);
                outputs.put(node.id(), output);
                running--;
                succeededCount++;
                enqueueEventLocked(listener ->
                        listener.nodeSucceeded(executionId, node.id(), output));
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
                flushEvents();
                dispatch();
            }
        }

        private void onAttemptFailed(Attempt attempt, Throwable failure) {
            Completion completion = null;
            synchronized (lock) {
                if (isStaleLocked(attempt)) {
                    cancelTimer(attempt);
                    return;
                }
                cancelTimer(attempt);
                Node node = attempt.node;
                currentAttempts.remove(node.id());
                if (!attempt.fallback && dag.fallbackMethod(node.id()) != null) {
                    enqueueEventLocked(listener ->
                            listener.nodeFallbackStarted(executionId, node.id(), failure));
                    try {
                        submitAttemptLocked(node, true, attempt.args);
                    } catch (RuntimeException rejection) {
                        completion = nodeFailedLocked(node, rejection, true);
                    }
                } else {
                    completion = nodeFailedLocked(node, failure, attempt.fallback);
                }
            }
            if (completion != null) {
                publish(completion);
            }
        }

        private void onAttemptTimeout(Attempt attempt) {
            Completion completion = null;
            synchronized (lock) {
                if (isStaleLocked(attempt)) {
                    return;
                }
                attempt.timedOut = true;
                if (attempt.thread != null) {
                    attempt.thread.interrupt();
                }
                Node node = attempt.node;
                currentAttempts.remove(node.id());
                if (!attempt.fallback && dag.fallbackMethod(node.id()) != null) {
                    Throwable cause = timeoutFailure(attempt);
                    enqueueEventLocked(listener ->
                            listener.nodeFallbackStarted(executionId, node.id(), cause));
                    try {
                        submitAttemptLocked(node, true, attempt.args);
                    } catch (RuntimeException rejection) {
                        completion = nodeFailedLocked(node, rejection, true);
                    }
                } else {
                    completion = nodeFailedLocked(node, timeoutFailure(attempt),
                            attempt.fallback);
                }
            }
            if (completion != null) {
                publish(completion);
            }
        }

        private boolean isStaleLocked(Attempt attempt) {
            Node node = attempt.node;
            return terminal || attempt.timedOut || nodeStatuses.get(node.id()) != Status.RUNNING
                    || currentAttempts.get(node.id()) != attempt;
        }

        private Completion nodeFailedLocked(Node node, Throwable failure, boolean usedFallback) {
            nodeStatuses.put(node.id(), Status.FAILED);
            enqueueEventLocked(listener -> listener.nodeFailed(executionId, node.id(), failure));
            if (usedFallback) {
                fallbackNodes.add(node.id());
            }
            running--;
            currentAttempts.remove(node.id());
            return finishLocked(Status.FAILED, node.id(), failure);
        }

        private static TimeoutException timeoutFailure(Attempt attempt) {
            return new TimeoutException("Node '" + attempt.node.id() + "' "
                    + (attempt.fallback ? "fallback" : "main logic")
                    + " timed out after " + attempt.timeout.toMillis() + "ms");
        }

        private static void cancelTimer(Attempt attempt) {
            if (attempt.timer != null) {
                attempt.timer.cancel(false);
                attempt.timer = null;
            }
        }

        private Completion finishLocked(Status finalStatus, String failedNodeId, Throwable failure) {
            terminal = true;
            List<Thread> threadsToInterrupt = new ArrayList<>();
            List<String> cancelledNodeIds = new ArrayList<>();
            for (Map.Entry<String, Status> entry : nodeStatuses.entrySet()) {
                Status nodeStatus = entry.getValue();
                if (nodeStatus == Status.PENDING
                        || (nodeStatus == Status.RUNNING && !entry.getKey().equals(failedNodeId))) {
                    entry.setValue(Status.CANCELLED);
                    cancelledNodeIds.add(entry.getKey());
                }
            }
            for (Map.Entry<String, Attempt> entry : currentAttempts.entrySet()) {
                Attempt attempt = entry.getValue();
                cancelTimer(attempt);
                Thread thread = attempt.thread;
                if (thread != null && !entry.getKey().equals(failedNodeId)) {
                    threadsToInterrupt.add(thread);
                }
            }
            currentAttempts.clear();
            ready.clear();
            ExecutionResult result = new ExecutionResult(
                    executionId, finalStatus, nodeStatuses, outputs, fallbackNodes,
                    failedNodeId, failure);
            for (String cancelledNodeId : cancelledNodeIds) {
                enqueueEventLocked(listener ->
                        listener.nodeCancelled(executionId, cancelledNodeId));
            }
            enqueueEventLocked(listener -> listener.workflowFinished(executionId, result));
            return new Completion(finalStatus, result, threadsToInterrupt);
        }

        private void publish(Completion completion) {
            for (Thread thread : completion.threadsToInterrupt) {
                if (thread != Thread.currentThread()) {
                    thread.interrupt();
                }
            }
            handle.setStatus(completion.status);
            flushEvents();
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

        private final class Attempt {
            private final Node node;
            private final Method method;
            private final List<Object> args;
            private final boolean fallback;
            private final Duration timeout;

            private Thread thread;
            private ScheduledFuture<?> timer;
            private boolean timedOut;

            private Attempt(Node node, Method method, List<Object> args, boolean fallback) {
                this.node = node;
                this.method = method;
                this.args = args;
                this.fallback = fallback;
                this.timeout = node.timeout().orElse(null);
            }
        }

        private static final class QueuedEvent {
            private final long seq;
            private final Consumer<ExecutionListener> callback;

            private QueuedEvent(long seq, Consumer<ExecutionListener> callback) {
                this.seq = seq;
                this.callback = callback;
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
