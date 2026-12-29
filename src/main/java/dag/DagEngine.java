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
import java.util.concurrent.Executors;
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
 *
 * <p>Listener callbacks are dispatched asynchronously on engine-owned daemon threads, never on the
 * caller thread of {@link #execute(Dag, Context)}.
 */
public final class DagEngine implements AutoCloseable {

    private static final int DEFAULT_TASK_QUEUE_CAPACITY = 1024;

    private final ExecutorService executor;
    private final boolean ownsExecutor;
    private final ScheduledExecutorService timeoutScheduler;
    private final ExecutorService eventExecutor;
    private final List<ExecutionListener> listeners;

    private DagEngine(ExecutorService executor, boolean ownsExecutor,
                      List<ExecutionListener> listeners) {
        this.executor = executor;
        this.ownsExecutor = ownsExecutor;
        this.timeoutScheduler = createTimeoutScheduler();
        this.eventExecutor = createEventExecutor();
        this.listeners = listeners;
    }

    /**
     * Shuts down the engine's self-created executor, if any. An executor provided by the caller is
     * not shut down.
     */
    @Override
    public void close() {
        timeoutScheduler.shutdownNow();
        eventExecutor.shutdown();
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
        Execution execution = new Execution(
                dag, executor, timeoutScheduler, eventExecutor, context, listeners);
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

    private static ExecutorService createEventExecutor() {
        AtomicInteger threadCount = new AtomicInteger();
        return Executors.newCachedThreadPool(runnable -> {
            Thread thread = new Thread(runnable, "dag-engine-events-" + threadCount.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        });
    }

    private static final class Execution {

        private final Dag dag;
        private final ExecutorService executor;
        private final Context context;
        private final ScheduledExecutorService timeoutScheduler;
        private final ExecutorService eventExecutor;
        private final List<ExecutionListener> listeners;
        private final String executionId = UUID.randomUUID().toString();
        private final ExecutionHandle handle;
        private final Object lock = new Object();
        private final Object eventMonitor = new Object();
        private final Deque<QueuedEvent> eventQueue = new ArrayDeque<>();
        private long lastEnqueuedSeq;
        private long deliveredSeq;
        private boolean drainScheduled;
        private final Map<String, Status> nodeStatuses = new LinkedHashMap<>();
        private final Map<String, Object> outputs = new LinkedHashMap<>();
        private final Set<String> fallbackNodes = new LinkedHashSet<>();
        private final Map<String, Node> nodesById = new LinkedHashMap<>();
        private final Map<String, List<Edge>> incomingEdges = new LinkedHashMap<>();
        private final Map<String, List<Edge>> outgoingEdges = new LinkedHashMap<>();
        private final Map<String, Integer> remainingPredecessors = new LinkedHashMap<>();
        private final Map<String, Attempt> currentAttempts = new LinkedHashMap<>();
        private final Set<Attempt> liveAttempts = new LinkedHashSet<>();
        private final Deque<Node> ready = new ArrayDeque<>();
        private final Integer maxParallelism;

        private int running;
        private int succeededCount;
        private boolean terminal;
        private boolean dispatching;

        private Execution(Dag dag, ExecutorService executor,
                          ScheduledExecutorService timeoutScheduler,
                          ExecutorService eventExecutor, Context context,
                          List<ExecutionListener> listeners) {
            this.dag = dag;
            this.executor = executor;
            this.timeoutScheduler = timeoutScheduler;
            this.eventExecutor = eventExecutor;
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
            scheduleEventDrain();
            dispatch();
            return handle;
        }

        /**
         * Queues a listener notification in event order. Callers that perform state transitions
         * must call this while holding {@link #lock} so the queue order matches transition order.
         *
         * @return the event's sequence number
         */
        private long enqueueEventLocked(Consumer<ExecutionListener> callback) {
            return enqueueEventLocked(callback, null);
        }

        private long enqueueEventLocked(Consumer<ExecutionListener> callback,
                                        Runnable afterDelivered) {
            synchronized (eventMonitor) {
                long seq = ++lastEnqueuedSeq;
                eventQueue.addLast(new QueuedEvent(seq, callback, afterDelivered));
                return seq;
            }
        }

        /**
         * Ensures a single drainer task is scheduled on the engine's event executor. The drainer
         * delivers queued events in sequence order to every listener; if a listener callback
         * triggers new state transitions (for example by calling {@code cancel()}), the new events
         * are appended to the same queue and delivered afterwards, never re-entrantly.
         */
        private void scheduleEventDrain() {
            synchronized (eventMonitor) {
                if (drainScheduled) {
                    return;
                }
                drainScheduled = true;
            }
            try {
                eventExecutor.execute(this::drainEvents);
            } catch (RuntimeException rejected) {
                // The internal event pool is shut down; still deliver queued events.
                drainEvents();
            }
        }

        private void drainEvents() {
            while (true) {
                QueuedEvent event;
                synchronized (eventMonitor) {
                    event = eventQueue.pollFirst();
                    if (event == null) {
                        drainScheduled = false;
                        eventMonitor.notifyAll();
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
                if (event.afterDelivered != null) {
                    try {
                        event.afterDelivered.run();
                    } catch (Throwable ignored) {
                        // Post-delivery actions must not stall the drainer.
                    }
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

        private void awaitEventDelivery(long sequence) {
            synchronized (eventMonitor) {
                while (deliveredSeq < sequence) {
                    try {
                        eventMonitor.wait();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                }
            }
        }

        private void cancel() {
            synchronized (lock) {
                if (terminal) {
                    return;
                }
                finishLocked(Status.CANCELLED, null, null);
            }
            scheduleEventDrain();
        }

        private void dispatch() {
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
                        long nodeStartedSeq = enqueueEventLocked(listener ->
                                listener.nodeStarted(executionId, next.id()));
                        try {
                            submitAttemptLocked(next, AttemptKind.MAIN,
                                    argumentsForLocked(next), nodeStartedSeq);
                        } catch (RuntimeException rejection) {
                            failNodeLocked(next, rejection, AttemptKind.MAIN);
                            break;
                        }
                    }
                } finally {
                    dispatching = false;
                }
            }
            scheduleEventDrain();
        }

        private List<Object> argumentsForLocked(Node node) {
            List<Object> args = new ArrayList<>();
            for (Edge edge : incomingEdges.get(node.id())) {
                args.add(outputs.get(edge.from().id()));
            }
            return args;
        }

        private void submitAttemptLocked(Node node, AttemptKind kind, List<Object> args,
                                         long startEventSeq) {
            Method method = kind.isFallback()
                    ? dag.fallbackMethod(node.id())
                    : dag.executeMethod(node.id());
            Attempt attempt = new Attempt(node, method, args, kind, startEventSeq);
            currentAttempts.put(node.id(), attempt);
            if (kind.isFallback()) {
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
                liveAttempts.add(attempt);
                if (attempt.timeout != null) {
                    attempt.timer = timeoutScheduler.schedule(() -> onAttemptTimeout(attempt),
                            attempt.timeout.toNanos(), TimeUnit.NANOSECONDS);
                }
            }
            try {
                // Deliver events queued before this attempt (workflowStarted, nodeStarted, or
                // nodeFallbackStarted) synchronously to listeners before running node logic.
                awaitEventDelivery(attempt.startEventSeq);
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
            } finally {
                synchronized (lock) {
                    liveAttempts.remove(attempt);
                }
                Thread.interrupted();
            }
        }

        private void onAttemptCompleted(Attempt attempt, Object output) {
            boolean finished = false;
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
                    finishLocked(Status.SUCCEEDED, null, null);
                    finished = true;
                }
            }
            scheduleEventDrain();
            if (!finished) {
                dispatch();
            }
        }

        private void onAttemptFailed(Attempt attempt, Throwable failure) {
            synchronized (lock) {
                if (isStaleLocked(attempt)) {
                    cancelTimer(attempt);
                    return;
                }
                cancelTimer(attempt);
                handleAttemptFailureLocked(attempt, failure);
            }
            scheduleEventDrain();
        }

        private void onAttemptTimeout(Attempt attempt) {
            synchronized (lock) {
                if (isStaleLocked(attempt)) {
                    return;
                }
                attempt.timedOut = true;
                if (attempt.thread != null) {
                    attempt.thread.interrupt();
                }
                handleAttemptFailureLocked(attempt, timeoutFailure(attempt));
            }
            scheduleEventDrain();
        }

        /**
         * Shared failure path for thrown exceptions and timeouts: starts the fallback when a
         * primary attempt with a configured fallback failed, otherwise fails the node.
         */
        private void handleAttemptFailureLocked(Attempt attempt, Throwable failure) {
            Node node = attempt.node;
            currentAttempts.remove(node.id());
            if (attempt.kind == AttemptKind.MAIN && dag.fallbackMethod(node.id()) != null) {
                startFallbackLocked(node, failure, attempt.args);
            } else {
                failNodeLocked(node, failure, attempt.kind);
            }
        }

        private void startFallbackLocked(Node node, Throwable cause, List<Object> args) {
            long fallbackStartedSeq = enqueueEventLocked(listener ->
                    listener.nodeFallbackStarted(executionId, node.id(), cause));
            try {
                submitAttemptLocked(node, AttemptKind.FALLBACK, args, fallbackStartedSeq);
            } catch (RuntimeException rejection) {
                failNodeLocked(node, rejection, AttemptKind.FALLBACK);
            }
        }

        private boolean isStaleLocked(Attempt attempt) {
            Node node = attempt.node;
            return terminal || attempt.timedOut || nodeStatuses.get(node.id()) != Status.RUNNING
                    || currentAttempts.get(node.id()) != attempt;
        }

        private void failNodeLocked(Node node, Throwable failure, AttemptKind kind) {
            nodeStatuses.put(node.id(), Status.FAILED);
            enqueueEventLocked(listener -> listener.nodeFailed(executionId, node.id(), failure));
            if (kind.isFallback()) {
                fallbackNodes.add(node.id());
            }
            running--;
            currentAttempts.remove(node.id());
            finishLocked(Status.FAILED, node.id(), failure);
        }

        private static TimeoutException timeoutFailure(Attempt attempt) {
            return new TimeoutException("Node '" + attempt.node.id() + "' "
                    + (attempt.kind.isFallback() ? "fallback" : "main logic")
                    + " timed out after " + attempt.timeout.toMillis() + "ms");
        }

        private static void cancelTimer(Attempt attempt) {
            if (attempt.timer != null) {
                attempt.timer.cancel(false);
                attempt.timer = null;
            }
        }

        private void finishLocked(Status finalStatus, String failedNodeId, Throwable failure) {
            terminal = true;
            handle.setStatus(finalStatus);
            List<String> cancelledNodeIds = new ArrayList<>();
            for (Map.Entry<String, Status> entry : nodeStatuses.entrySet()) {
                Status nodeStatus = entry.getValue();
                if (nodeStatus == Status.PENDING
                        || (nodeStatus == Status.RUNNING && !entry.getKey().equals(failedNodeId))) {
                    entry.setValue(Status.CANCELLED);
                    cancelledNodeIds.add(entry.getKey());
                }
            }
            // Interrupt every attempt whose thread is still alive, including attempts that were
            // abandoned after a timeout and are no longer in currentAttempts.
            for (Attempt attempt : liveAttempts) {
                cancelTimer(attempt);
                Thread thread = attempt.thread;
                if (thread != null && thread != Thread.currentThread()) {
                    thread.interrupt();
                }
            }
            for (Attempt attempt : currentAttempts.values()) {
                cancelTimer(attempt);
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
            enqueueEventLocked(
                    listener -> listener.workflowFinished(executionId, result),
                    () -> handle.future().complete(result));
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

        private enum AttemptKind {
            MAIN(false),
            FALLBACK(true);

            private final boolean fallback;

            AttemptKind(boolean fallback) {
                this.fallback = fallback;
            }

            boolean isFallback() {
                return fallback;
            }
        }

        private final class Attempt {
            private final Node node;
            private final Method method;
            private final List<Object> args;
            private final AttemptKind kind;
            private final long startEventSeq;
            private final Duration timeout;

            private Thread thread;
            private ScheduledFuture<?> timer;
            private boolean timedOut;

            private Attempt(Node node, Method method, List<Object> args, AttemptKind kind,
                            long startEventSeq) {
                this.node = node;
                this.method = method;
                this.args = args;
                this.kind = kind;
                this.startEventSeq = startEventSeq;
                this.timeout = node.timeout().orElse(null);
            }
        }

        private static final class QueuedEvent {
            private final long seq;
            private final Consumer<ExecutionListener> callback;
            private final Runnable afterDelivered;

            private QueuedEvent(long seq, Consumer<ExecutionListener> callback,
                                Runnable afterDelivered) {
                this.seq = seq;
                this.callback = callback;
                this.afterDelivered = afterDelivered;
            }
        }
    }
}
