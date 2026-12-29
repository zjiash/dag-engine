package dag;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DagExecutionListenerTest {

    static class SeedOperator implements Operator {
        @OpExecute
        public String execute() {
            return "seed";
        }
    }

    static class SuffixOperator implements Operator {
        @OpExecute
        public String execute(String input) {
            return input + "-suffix";
        }
    }

    static class FailingOperator implements Operator {
        final IllegalStateException failure = new IllegalStateException("boom");

        @OpExecute
        public String execute() {
            throw failure;
        }
    }

    static class FallbackSucceedsOperator implements Operator {
        final IllegalStateException primaryFailure = new IllegalStateException("primary-boom");

        @OpExecute
        public String execute() {
            throw primaryFailure;
        }

        @OpFallback
        public String fallback() {
            return "fallback-value";
        }
    }

    static class FallbackFailsOperator implements Operator {
        final IllegalStateException primaryFailure = new IllegalStateException("primary-boom");
        final IllegalStateException fallbackFailure = new IllegalStateException("fallback-boom");

        @OpExecute
        public String execute() {
            throw primaryFailure;
        }

        @OpFallback
        public String fallback() {
            throw fallbackFailure;
        }
    }

    static class BlockingOperator implements Operator {
        final CountDownLatch started = new CountDownLatch(1);
        final CountDownLatch interrupted = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);

        @OpExecute
        public String execute() throws InterruptedException {
            started.countDown();
            try {
                release.await();
                return "late";
            } catch (InterruptedException e) {
                interrupted.countDown();
                throw e;
            }
        }
    }

    static class BlockingPrimaryWithFallbackOperator implements Operator {
        final CountDownLatch started = new CountDownLatch(1);
        final CountDownLatch interrupted = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);

        @OpExecute
        public String execute() throws InterruptedException {
            started.countDown();
            try {
                release.await();
                return "late";
            } catch (InterruptedException e) {
                interrupted.countDown();
                throw e;
            }
        }

        @OpFallback
        public String fallback() {
            return "fallback-value";
        }
    }

    static class BlockingMatchOperator implements Operator {
        final CountDownLatch started = new CountDownLatch(1);
        final CountDownLatch interrupted = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);

        @OpExecute
        public String execute(String input) throws InterruptedException {
            started.countDown();
            try {
                release.await();
                return input + "-late";
            } catch (InterruptedException e) {
                interrupted.countDown();
                throw e;
            }
        }
    }

    static class FailingAfterLatchOperator implements Operator {
        final IllegalStateException failure = new IllegalStateException("boom");
        private final CountDownLatch waitFor;

        FailingAfterLatchOperator(CountDownLatch waitFor) {
            this.waitFor = waitFor;
        }

        @OpExecute
        public String execute() throws InterruptedException {
            waitFor.await(5, TimeUnit.SECONDS);
            throw failure;
        }
    }

    static class CountingOperator implements Operator {
        final AtomicInteger calls = new AtomicInteger();

        @OpExecute
        public String execute(String input) {
            calls.incrementAndGet();
            return input;
        }
    }

    static class InputFallbackOperator implements Operator {
        final IllegalStateException primaryFailure = new IllegalStateException("primary-boom");

        @OpExecute
        public String execute(String input) {
            throw primaryFailure;
        }

        @OpFallback
        public String fallback(String input) {
            return input + "-fallback";
        }
    }

    static final class RecordingListener {
        final String label;
        final List<String> events = Collections.synchronizedList(new ArrayList<>());
        final List<String> executionIds = Collections.synchronizedList(new ArrayList<>());
        final List<String> callLog;
        final AtomicReference<Object> lastOutput = new AtomicReference<>();
        final AtomicReference<Throwable> lastNodeFailure = new AtomicReference<>();
        final AtomicReference<Throwable> lastFallbackCause = new AtomicReference<>();
        final AtomicReference<ExecutionResult> lastResult = new AtomicReference<>();

        RecordingListener(String label, List<String> callLog) {
            this.label = label;
            this.callLog = callLog;
        }

        ExecutionListener asListener() {
            return new ExecutionListener() {
                @Override
                public void workflowStarted(String executionId) {
                    record(executionId, "workflowStarted");
                }

                @Override
                public void nodeStarted(String executionId, String nodeId) {
                    record(executionId, "nodeStarted:" + nodeId);
                }

                @Override
                public void nodeSucceeded(String executionId, String nodeId, Object output) {
                    lastOutput.set(output);
                    record(executionId, "nodeSucceeded:" + nodeId);
                }

                @Override
                public void nodeFailed(String executionId, String nodeId, Throwable failure) {
                    lastNodeFailure.set(failure);
                    record(executionId, "nodeFailed:" + nodeId);
                }

                @Override
                public void nodeCancelled(String executionId, String nodeId) {
                    record(executionId, "nodeCancelled:" + nodeId);
                }

                @Override
                public void nodeFallbackStarted(String executionId, String nodeId, Throwable cause) {
                    lastFallbackCause.set(cause);
                    record(executionId, "nodeFallbackStarted:" + nodeId);
                }

                @Override
                public void workflowFinished(String executionId, ExecutionResult result) {
                    lastResult.set(result);
                    record(executionId, "workflowFinished");
                }

                private void record(String executionId, String event) {
                    events.add(event);
                    executionIds.add(executionId);
                    if (callLog != null) {
                        callLog.add(label + ":" + event);
                    }
                }
            };
        }
    }

    static final class AllEventScenario {
        final Dag dag;
        final BlockingMatchOperator blocking;
        final FailingAfterLatchOperator failing;
        final CountingOperator pending;
        final InputFallbackOperator fallback;

        AllEventScenario(Dag dag, BlockingMatchOperator blocking,
                         FailingAfterLatchOperator failing, CountingOperator pending,
                         InputFallbackOperator fallback) {
            this.dag = dag;
            this.blocking = blocking;
            this.failing = failing;
            this.pending = pending;
            this.fallback = fallback;
        }
    }

    private static final List<String> ALL_EVENT_SCENARIO_EVENTS = List.of(
            "workflowStarted",
            "nodeStarted:a",
            "nodeStarted:c",
            "nodeSucceeded:a",
            "nodeStarted:b",
            "nodeFallbackStarted:b",
            "nodeSucceeded:b",
            "nodeStarted:e",
            "nodeFailed:c",
            "nodeCancelled:e",
            "nodeCancelled:d",
            "workflowFinished");

    private static AllEventScenario allEventScenario() {
        InputFallbackOperator fallback = new InputFallbackOperator();
        BlockingMatchOperator blocking = new BlockingMatchOperator();
        FailingAfterLatchOperator failing = new FailingAfterLatchOperator(blocking.started);
        CountingOperator pending = new CountingOperator();
        Node a = node("a", new SeedOperator());
        Node b = node("b", fallback);
        Node e = node("e", blocking);
        Node c = node("c", failing);
        Node d = node("d", pending);
        Dag dag = Dag.builder()
                .nodes(a, b, e, c, d)
                .edges(
                        Edge.from(a).to(b),
                        Edge.from(b).to(e),
                        Edge.from(c).to(d))
                .build();
        return new AllEventScenario(dag, blocking, failing, pending, fallback);
    }

    private static ExecutionResult runAllEventScenario(AllEventScenario scenario,
                                                       ExecutionListener... listeners)
            throws Exception {
        ExecutorService executor = TestExecutors.daemonPool(2);
        try {
            DagEngine.Builder builder = DagEngine.builder().executor(executor);
            if (listeners.length > 0) {
                builder.listeners(listeners);
            }
            try (DagEngine engine = builder.build()) {
                ExecutionResult result = engine.execute(scenario.dag)
                        .future().get(5, TimeUnit.SECONDS);
                assertTrue(scenario.blocking.interrupted.await(5, TimeUnit.SECONDS));
                return result;
            }
        } finally {
            scenario.blocking.release.countDown();
            executor.shutdownNow();
        }
    }

    private static Node node(String id, Operator operator) {
        return Node.builder().id(id).operator(operator).build();
    }

    @Test
    void successfulExecutionEmitsWorkflowAndNodeEventsInOrder() throws Exception {
        List<String> events = Collections.synchronizedList(new ArrayList<>());
        List<String> eventExecutionIds = Collections.synchronizedList(new ArrayList<>());
        List<Object> succeededOutputs = Collections.synchronizedList(new ArrayList<>());
        AtomicReference<ExecutionResult> finishedResult = new AtomicReference<>();
        ExecutionListener listener = new ExecutionListener() {
            @Override
            public void workflowStarted(String executionId) {
                events.add("workflowStarted");
                eventExecutionIds.add(executionId);
            }

            @Override
            public void nodeStarted(String executionId, String nodeId) {
                events.add("nodeStarted:" + nodeId);
                eventExecutionIds.add(executionId);
            }

            @Override
            public void nodeSucceeded(String executionId, String nodeId, Object output) {
                events.add("nodeSucceeded:" + nodeId);
                eventExecutionIds.add(executionId);
                succeededOutputs.add(output);
            }

            @Override
            public void workflowFinished(String executionId, ExecutionResult result) {
                events.add("workflowFinished");
                eventExecutionIds.add(executionId);
                finishedResult.set(result);
            }
        };
        Node source = node("source", new SeedOperator());
        Node target = node("target", new SuffixOperator());
        Dag dag = Dag.builder()
                .nodes(source, target)
                .edge(Edge.from(source).to(target))
                .build();

        try (DagEngine engine = DagEngine.builder().listener(listener).build()) {
            ExecutionHandle handle = engine.execute(dag);
            ExecutionResult result = handle.await();

            assertEquals(
                    List.of(
                            "workflowStarted",
                            "nodeStarted:source",
                            "nodeSucceeded:source",
                            "nodeStarted:target",
                            "nodeSucceeded:target",
                            "workflowFinished"),
                    events);
            for (String executionId : eventExecutionIds) {
                assertEquals(handle.executionId(), executionId);
            }
            assertEquals(List.of("seed", "seed-suffix"), succeededOutputs);
            assertSame(result, finishedResult.get());
            assertEquals(Status.SUCCEEDED, result.status());
        }
    }

    @Test
    void nodeFailureEmitsNodeFailedWithFailureBeforeWorkflowFinished() throws Exception {
        List<String> events = Collections.synchronizedList(new ArrayList<>());
        AtomicReference<Throwable> failedFailure = new AtomicReference<>();
        AtomicReference<ExecutionResult> finishedResult = new AtomicReference<>();
        ExecutionListener listener = new ExecutionListener() {
            @Override
            public void workflowStarted(String executionId) {
                events.add("workflowStarted");
            }

            @Override
            public void nodeStarted(String executionId, String nodeId) {
                events.add("nodeStarted:" + nodeId);
            }

            @Override
            public void nodeFailed(String executionId, String nodeId, Throwable failure) {
                events.add("nodeFailed:" + nodeId);
                failedFailure.set(failure);
            }

            @Override
            public void workflowFinished(String executionId, ExecutionResult result) {
                events.add("workflowFinished");
                finishedResult.set(result);
            }
        };
        FailingOperator operator = new FailingOperator();
        Dag dag = Dag.builder().node(node("failing", operator)).build();

        try (DagEngine engine = DagEngine.builder().listener(listener).build()) {
            ExecutionResult result = engine.execute(dag).await();

            assertEquals(
                    List.of(
                            "workflowStarted",
                            "nodeStarted:failing",
                            "nodeFailed:failing",
                            "workflowFinished"),
                    events);
            assertSame(operator.failure, failedFailure.get());
            assertSame(result, finishedResult.get());
            assertEquals(Status.FAILED, result.status());
        }
    }

    @Test
    void primaryFailureStartingFallbackEmitsNodeFallbackStartedBeforeNodeSucceeded()
            throws Exception {
        List<String> events = Collections.synchronizedList(new ArrayList<>());
        AtomicReference<Throwable> fallbackCause = new AtomicReference<>();
        AtomicReference<Object> succeededOutput = new AtomicReference<>();
        ExecutionListener listener = new ExecutionListener() {
            @Override
            public void workflowStarted(String executionId) {
                events.add("workflowStarted");
            }

            @Override
            public void nodeStarted(String executionId, String nodeId) {
                events.add("nodeStarted:" + nodeId);
            }

            @Override
            public void nodeFallbackStarted(String executionId, String nodeId, Throwable cause) {
                events.add("nodeFallbackStarted:" + nodeId);
                fallbackCause.set(cause);
            }

            @Override
            public void nodeSucceeded(String executionId, String nodeId, Object output) {
                events.add("nodeSucceeded:" + nodeId);
                succeededOutput.set(output);
            }

            @Override
            public void workflowFinished(String executionId, ExecutionResult result) {
                events.add("workflowFinished");
            }
        };
        FallbackSucceedsOperator operator = new FallbackSucceedsOperator();
        Dag dag = Dag.builder().node(node("node", operator)).build();

        try (DagEngine engine = DagEngine.builder().listener(listener).build()) {
            ExecutionResult result = engine.execute(dag).await();

            assertEquals(
                    List.of(
                            "workflowStarted",
                            "nodeStarted:node",
                            "nodeFallbackStarted:node",
                            "nodeSucceeded:node",
                            "workflowFinished"),
                    events);
            assertSame(operator.primaryFailure, fallbackCause.get());
            assertEquals("fallback-value", succeededOutput.get());
            assertEquals(Status.SUCCEEDED, result.status());
        }
    }

    @Test
    void failedFallbackEmitsNodeFallbackStartedThenNodeFailedWithFallbackFailure()
            throws Exception {
        List<String> events = Collections.synchronizedList(new ArrayList<>());
        AtomicReference<Throwable> fallbackCause = new AtomicReference<>();
        AtomicReference<Throwable> nodeFailure = new AtomicReference<>();
        ExecutionListener listener = new ExecutionListener() {
            @Override
            public void nodeStarted(String executionId, String nodeId) {
                events.add("nodeStarted:" + nodeId);
            }

            @Override
            public void nodeFallbackStarted(String executionId, String nodeId, Throwable cause) {
                events.add("nodeFallbackStarted:" + nodeId);
                fallbackCause.set(cause);
            }

            @Override
            public void nodeFailed(String executionId, String nodeId, Throwable failure) {
                events.add("nodeFailed:" + nodeId);
                nodeFailure.set(failure);
            }

            @Override
            public void workflowFinished(String executionId, ExecutionResult result) {
                events.add("workflowFinished");
            }
        };
        FallbackFailsOperator operator = new FallbackFailsOperator();
        Dag dag = Dag.builder().node(node("node", operator)).build();

        try (DagEngine engine = DagEngine.builder().listener(listener).build()) {
            ExecutionResult result = engine.execute(dag).await();

            assertEquals(
                    List.of(
                            "nodeStarted:node",
                            "nodeFallbackStarted:node",
                            "nodeFailed:node",
                            "workflowFinished"),
                    events);
            assertSame(operator.primaryFailure, fallbackCause.get());
            assertSame(operator.fallbackFailure, nodeFailure.get());
            assertEquals(Status.FAILED, result.status());
            assertTrue(result.usedFallback("node"));
        }
    }

    @Test
    void timeoutEnteringFallbackEmitsNodeFallbackStartedWithTimeoutCause() throws Exception {
        List<String> events = Collections.synchronizedList(new ArrayList<>());
        AtomicReference<Throwable> fallbackCause = new AtomicReference<>();
        ExecutionListener listener = new ExecutionListener() {
            @Override
            public void workflowStarted(String executionId) {
                events.add("workflowStarted");
            }

            @Override
            public void nodeStarted(String executionId, String nodeId) {
                events.add("nodeStarted:" + nodeId);
            }

            @Override
            public void nodeFallbackStarted(String executionId, String nodeId, Throwable cause) {
                events.add("nodeFallbackStarted:" + nodeId);
                fallbackCause.set(cause);
            }

            @Override
            public void nodeSucceeded(String executionId, String nodeId, Object output) {
                events.add("nodeSucceeded:" + nodeId);
            }

            @Override
            public void workflowFinished(String executionId, ExecutionResult result) {
                events.add("workflowFinished");
            }
        };
        BlockingPrimaryWithFallbackOperator operator = new BlockingPrimaryWithFallbackOperator();
        Node node = Node.builder().id("node").operator(operator)
                .timeout(Duration.ofMillis(150)).build();
        Dag dag = Dag.builder().node(node).build();

        try (DagEngine engine = DagEngine.builder().listener(listener).build()) {
            ExecutionResult result = engine.execute(dag).future().get(5, TimeUnit.SECONDS);

            assertEquals(
                    List.of(
                            "workflowStarted",
                            "nodeStarted:node",
                            "nodeFallbackStarted:node",
                            "nodeSucceeded:node",
                            "workflowFinished"),
                    events);
            assertTrue(fallbackCause.get() instanceof TimeoutException,
                    "fallback cause must be a TimeoutException, was " + fallbackCause.get());
            assertTrue(operator.interrupted.await(5, TimeUnit.SECONDS));
            assertEquals("fallback-value", result.output("node", String.class));
            assertTrue(result.usedFallback("node"));
        } finally {
            operator.release.countDown();
        }
    }

    @Test
    void timeoutWithoutFallbackEmitsNodeFailedWithTimeoutFailure() throws Exception {
        List<String> events = Collections.synchronizedList(new ArrayList<>());
        AtomicReference<Throwable> nodeFailure = new AtomicReference<>();
        ExecutionListener listener = new ExecutionListener() {
            @Override
            public void nodeStarted(String executionId, String nodeId) {
                events.add("nodeStarted:" + nodeId);
            }

            @Override
            public void nodeFailed(String executionId, String nodeId, Throwable failure) {
                events.add("nodeFailed:" + nodeId);
                nodeFailure.set(failure);
            }

            @Override
            public void workflowFinished(String executionId, ExecutionResult result) {
                events.add("workflowFinished");
            }
        };
        BlockingOperator operator = new BlockingOperator();
        Node node = Node.builder().id("node").operator(operator)
                .timeout(Duration.ofMillis(150)).build();
        Dag dag = Dag.builder().node(node).build();

        try (DagEngine engine = DagEngine.builder().listener(listener).build()) {
            ExecutionResult result = engine.execute(dag).future().get(5, TimeUnit.SECONDS);

            assertEquals(
                    List.of("nodeStarted:node", "nodeFailed:node", "workflowFinished"),
                    events);
            assertTrue(nodeFailure.get() instanceof TimeoutException,
                    "node failure must be a TimeoutException, was " + nodeFailure.get());
            assertTrue(operator.interrupted.await(5, TimeUnit.SECONDS));
            assertEquals(Status.FAILED, result.status());
        } finally {
            operator.release.countDown();
        }
    }

    @Test
    void cancelEmitsNodeCancelledForRunningAndPendingNodesBeforeWorkflowFinished()
            throws Exception {
        ExecutorService executor = TestExecutors.daemonPool(2);
        try {
            List<String> events = Collections.synchronizedList(new ArrayList<>());
            AtomicReference<ExecutionResult> finishedResult = new AtomicReference<>();
            ExecutionListener listener = new ExecutionListener() {
                @Override
                public void workflowStarted(String executionId) {
                    events.add("workflowStarted");
                }

                @Override
                public void nodeStarted(String executionId, String nodeId) {
                    events.add("nodeStarted:" + nodeId);
                }

                @Override
                public void nodeSucceeded(String executionId, String nodeId, Object output) {
                    events.add("nodeSucceeded:" + nodeId);
                }

                @Override
                public void nodeCancelled(String executionId, String nodeId) {
                    events.add("nodeCancelled:" + nodeId);
                }

                @Override
                public void workflowFinished(String executionId, ExecutionResult result) {
                    events.add("workflowFinished");
                    finishedResult.set(result);
                }
            };
            BlockingMatchOperator running = new BlockingMatchOperator();
            CountingOperator pending = new CountingOperator();
            Node okNode = node("ok", new SeedOperator());
            Node runningNode = node("running", running);
            Node pendingNode = node("pending", pending);
            Dag dag = Dag.builder()
                    .nodes(okNode, runningNode, pendingNode)
                    .edges(
                            Edge.from(okNode).to(runningNode),
                            Edge.from(runningNode).to(pendingNode))
                    .build();

            try (DagEngine engine = DagEngine.builder().executor(executor)
                    .listener(listener).build()) {
                ExecutionHandle handle = engine.execute(dag);
                assertTrue(running.started.await(5, TimeUnit.SECONDS));
                handle.cancel();
                ExecutionResult result = handle.future().get(5, TimeUnit.SECONDS);

                assertEquals(
                        List.of(
                                "workflowStarted",
                                "nodeStarted:ok",
                                "nodeSucceeded:ok",
                                "nodeStarted:running",
                                "nodeCancelled:running",
                                "nodeCancelled:pending",
                                "workflowFinished"),
                        events);
                assertTrue(running.interrupted.await(5, TimeUnit.SECONDS));
                assertEquals(0, pending.calls.get(), "PENDING node must never be dispatched");
                assertEquals(Status.CANCELLED, result.status());
                assertSame(result, finishedResult.get());

                handle.cancel();
                assertEquals(Status.CANCELLED, result.status());
                assertEquals(7, events.size(), "repeated cancel must not emit duplicate events");
            } finally {
                running.release.countDown();
            }
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void failFastEmitsNodeFailedAndNodeCancelledForCancelledNodes() throws Exception {
        ExecutorService executor = TestExecutors.daemonPool(2);
        try {
            List<String> events = Collections.synchronizedList(new ArrayList<>());
            AtomicReference<Throwable> nodeFailure = new AtomicReference<>();
            ExecutionListener listener = new ExecutionListener() {
                @Override
                public void workflowStarted(String executionId) {
                    events.add("workflowStarted");
                }

                @Override
                public void nodeStarted(String executionId, String nodeId) {
                    events.add("nodeStarted:" + nodeId);
                }

                @Override
                public void nodeFailed(String executionId, String nodeId, Throwable failure) {
                    events.add("nodeFailed:" + nodeId);
                    nodeFailure.set(failure);
                }

                @Override
                public void nodeCancelled(String executionId, String nodeId) {
                    events.add("nodeCancelled:" + nodeId);
                }

                @Override
                public void workflowFinished(String executionId, ExecutionResult result) {
                    events.add("workflowFinished");
                }
            };
            BlockingOperator running = new BlockingOperator();
            FailingAfterLatchOperator failing = new FailingAfterLatchOperator(running.started);
            CountingOperator pending = new CountingOperator();
            Node runningNode = node("running", running);
            Node failingNode = node("failing", failing);
            Node pendingNode = node("pending", pending);
            Dag dag = Dag.builder()
                    .nodes(runningNode, failingNode, pendingNode)
                    .edge(Edge.from(failingNode).to(pendingNode))
                    .build();

            try (DagEngine engine = DagEngine.builder().executor(executor)
                    .listener(listener).build()) {
                ExecutionResult result = engine.execute(dag).future().get(5, TimeUnit.SECONDS);

                assertEquals(
                        List.of(
                                "workflowStarted",
                                "nodeStarted:running",
                                "nodeStarted:failing",
                                "nodeFailed:failing",
                                "nodeCancelled:running",
                                "nodeCancelled:pending",
                                "workflowFinished"),
                        events);
                assertSame(failing.failure, nodeFailure.get());
                assertTrue(running.interrupted.await(5, TimeUnit.SECONDS));
                assertEquals(0, pending.calls.get());
                assertEquals(Status.FAILED, result.status());
            } finally {
                running.release.countDown();
            }
        } finally {
            executor.shutdownNow();
        }
    }

    static final class ThrowingListener implements ExecutionListener {
        private final Throwable toThrow;

        ThrowingListener(Throwable toThrow) {
            this.toThrow = toThrow;
        }

        private void fail() {
            if (toThrow instanceof RuntimeException runtime) {
                throw runtime;
            }
            if (toThrow instanceof Error error) {
                throw error;
            }
            throw new AssertionError(toThrow);
        }

        @Override
        public void workflowStarted(String executionId) {
            fail();
        }

        @Override
        public void nodeStarted(String executionId, String nodeId) {
            fail();
        }

        @Override
        public void nodeSucceeded(String executionId, String nodeId, Object output) {
            fail();
        }

        @Override
        public void nodeFailed(String executionId, String nodeId, Throwable failure) {
            fail();
        }

        @Override
        public void nodeCancelled(String executionId, String nodeId) {
            fail();
        }

        @Override
        public void nodeFallbackStarted(String executionId, String nodeId, Throwable cause) {
            fail();
        }

        @Override
        public void workflowFinished(String executionId, ExecutionResult result) {
            fail();
        }
    }

    @Test
    void multipleListenersReceiveAllSevenEventTypesInRegistrationOrder() throws Exception {
        AllEventScenario scenario = allEventScenario();
        List<String> callLog = Collections.synchronizedList(new ArrayList<>());
        RecordingListener first = new RecordingListener("first", callLog);
        RecordingListener second = new RecordingListener("second", callLog);

        ExecutionResult result = runAllEventScenario(
                scenario, first.asListener(), second.asListener());

        assertEquals(ALL_EVENT_SCENARIO_EVENTS, first.events);
        assertEquals(ALL_EVENT_SCENARIO_EVENTS, second.events);
        assertEquals(ALL_EVENT_SCENARIO_EVENTS.size() * 2, callLog.size());
        for (int i = 0; i < ALL_EVENT_SCENARIO_EVENTS.size(); i++) {
            String event = ALL_EVENT_SCENARIO_EVENTS.get(i);
            assertEquals("first:" + event, callLog.get(2 * i),
                    "first registered listener must be notified first for " + event);
            assertEquals("second:" + event, callLog.get(2 * i + 1),
                    "second registered listener must follow first for " + event);
        }
        for (String executionId : first.executionIds) {
            assertEquals(result.executionId(), executionId);
        }
        for (String executionId : second.executionIds) {
            assertEquals(result.executionId(), executionId);
        }
        assertEquals("seed-fallback", first.lastOutput.get());
        assertSame(scenario.fallback.primaryFailure, first.lastFallbackCause.get());
        assertSame(scenario.failing.failure, first.lastNodeFailure.get());
        assertSame(result, first.lastResult.get());
        assertSame(result, second.lastResult.get());
        assertEquals(Status.FAILED, result.status());
        assertEquals("c", result.failedNodeId().orElseThrow());
        assertSame(scenario.failing.failure, result.failure().orElseThrow());
        assertEquals(0, scenario.pending.calls.get());
    }

    @Test
    void listenerExceptionsAreIsolatedFromExecutionAndOtherListeners() throws Exception {
        AllEventScenario scenario = allEventScenario();
        ExecutionListener runtimeThrower = new ThrowingListener(
                new IllegalStateException("listener-runtime-boom"));
        ExecutionListener errorThrower = new ThrowingListener(
                new AssertionError("listener-error-boom"));
        RecordingListener recorder = new RecordingListener("recorder", null);

        ExecutionResult result = runAllEventScenario(
                scenario, runtimeThrower, errorThrower, recorder.asListener());

        assertEquals(ALL_EVENT_SCENARIO_EVENTS, recorder.events);
        assertEquals(Status.FAILED, result.status());
        assertEquals("c", result.failedNodeId().orElseThrow());
        assertSame(scenario.failing.failure, result.failure().orElseThrow());
        assertSame(result, recorder.lastResult.get());
        assertEquals(0, scenario.pending.calls.get());
    }

    @Test
    void engineLevelListenerReceivesEventsForEveryExecution() throws Exception {
        List<String> startedIds = Collections.synchronizedList(new ArrayList<>());
        List<Status> finishedStatuses = Collections.synchronizedList(new ArrayList<>());
        ExecutionListener listener = new ExecutionListener() {
            @Override
            public void workflowStarted(String executionId) {
                startedIds.add(executionId);
            }

            @Override
            public void workflowFinished(String executionId, ExecutionResult result) {
                finishedStatuses.add(result.status());
            }
        };
        Dag dag = Dag.builder().node(node("node", new SeedOperator())).build();
        try (DagEngine engine = DagEngine.builder().listener(listener).build()) {
            String firstId = engine.execute(dag).await().executionId();
            String secondId = engine.execute(dag).await().executionId();

            assertEquals(List.of(firstId, secondId), startedIds);
            assertEquals(List.of(Status.SUCCEEDED, Status.SUCCEEDED), finishedStatuses);
        }
    }

    @Test
    void nullListenersAreRejected() {
        assertThrows(NullPointerException.class, () -> DagEngine.builder().listener(null));
        assertThrows(NullPointerException.class,
                () -> DagEngine.builder().listeners((ExecutionListener[]) null));
        assertThrows(NullPointerException.class,
                () -> DagEngine.builder().listeners(new ExecutionListener[] {null}));
    }

    @Test
    void nodeStartedCallbackRunsSynchronouslyBeforeNodeLogicStarts() throws Exception {
        CountDownLatch callbackEntered = new CountDownLatch(1);
        CountDownLatch releaseCallback = new CountDownLatch(1);
        CountDownLatch operatorStarted = new CountDownLatch(1);
        ExecutionListener listener = new ExecutionListener() {
            @Override
            public void nodeStarted(String executionId, String nodeId) {
                callbackEntered.countDown();
                try {
                    releaseCallback.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        };
        Operator operator = new Operator() {
            @OpExecute
            public String execute() {
                operatorStarted.countDown();
                return "ok";
            }
        };
        Dag dag = Dag.builder().node(node("node", operator)).build();

        try (DagEngine engine = DagEngine.builder().listener(listener).build()) {
            ExecutionHandle handle = engine.execute(dag);
            try {
                assertTrue(callbackEntered.await(5, TimeUnit.SECONDS));
                assertFalse(operatorStarted.await(200, TimeUnit.MILLISECONDS),
                        "node logic must not start until nodeStarted callback returns");
                assertFalse(handle.future().isDone());
            } finally {
                releaseCallback.countDown();
            }
            ExecutionResult result = handle.future().get(5, TimeUnit.SECONDS);
            assertEquals(Status.SUCCEEDED, result.status());
            assertEquals("ok", result.output("node", String.class));
            assertTrue(operatorStarted.await(5, TimeUnit.SECONDS));
        } finally {
            releaseCallback.countDown();
        }
    }

    @Test
    void workflowFinishedCallbackRunsSynchronouslyBeforeResultCompletes() throws Exception {
        CountDownLatch callbackEntered = new CountDownLatch(1);
        CountDownLatch releaseCallback = new CountDownLatch(1);
        ExecutionListener listener = new ExecutionListener() {
            @Override
            public void workflowFinished(String executionId, ExecutionResult result) {
                callbackEntered.countDown();
                try {
                    releaseCallback.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        };
        Dag dag = Dag.builder().node(node("node", new SeedOperator())).build();

        try (DagEngine engine = DagEngine.builder().listener(listener).build()) {
            ExecutionHandle handle = engine.execute(dag);
            try {
                assertTrue(callbackEntered.await(5, TimeUnit.SECONDS));
                assertFalse(handle.future().isDone(),
                        "execution result must not complete before workflowFinished returns");
            } finally {
                releaseCallback.countDown();
            }
            ExecutionResult result = handle.future().get(5, TimeUnit.SECONDS);
            assertEquals(Status.SUCCEEDED, result.status());
        } finally {
            releaseCallback.countDown();
        }
    }

    @Test
    void nodeFallbackStartedIsDeliveredBeforeFallbackRuns() throws Exception {
        List<String> order = Collections.synchronizedList(new ArrayList<>());
        ExecutionListener listener = new ExecutionListener() {
            @Override
            public void nodeFallbackStarted(String executionId, String nodeId, Throwable cause) {
                order.add("event:" + nodeId);
            }
        };
        Operator operator = new Operator() {
            @OpExecute
            public String execute() {
                throw new IllegalStateException("primary-boom");
            }

            @OpFallback
            public String fallback() {
                order.add("fallback");
                return "fallback-value";
            }
        };
        Dag dag = Dag.builder().node(node("node", operator)).build();

        try (DagEngine engine = DagEngine.builder().listener(listener).build()) {
            ExecutionResult result = engine.execute(dag).await();

            assertEquals(Status.SUCCEEDED, result.status());
            assertEquals("fallback-value", result.output("node", String.class));
            assertEquals(List.of("event:node", "fallback"), order);
        }
    }

    static class RecordingEventsListener implements ExecutionListener {
        final List<String> events;

        RecordingEventsListener(List<String> events) {
            this.events = events;
        }

        @Override
        public void workflowStarted(String executionId) {
            events.add("workflowStarted");
        }

        @Override
        public void nodeStarted(String executionId, String nodeId) {
            events.add("nodeStarted:" + nodeId);
        }

        @Override
        public void nodeSucceeded(String executionId, String nodeId, Object output) {
            events.add("nodeSucceeded:" + nodeId);
        }

        @Override
        public void nodeFailed(String executionId, String nodeId, Throwable failure) {
            events.add("nodeFailed:" + nodeId);
        }

        @Override
        public void nodeCancelled(String executionId, String nodeId) {
            events.add("nodeCancelled:" + nodeId);
        }

        @Override
        public void nodeFallbackStarted(String executionId, String nodeId, Throwable cause) {
            events.add("nodeFallbackStarted:" + nodeId);
        }

        @Override
        public void workflowFinished(String executionId, ExecutionResult result) {
            events.add("workflowFinished");
        }
    }

    private static void awaitQuietly(CountDownLatch latch) {
        try {
            latch.await(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static Thread executeOnCallerThread(DagEngine engine, Dag dag,
                                                AtomicReference<ExecutionHandle> handleRef,
                                                CountDownLatch executeReturned) {
        Thread caller = new Thread(() -> {
            handleRef.set(engine.execute(dag));
            executeReturned.countDown();
        });
        caller.setDaemon(true);
        caller.start();
        return caller;
    }

    @Test
    void blockingWorkflowStartedListenerDoesNotBlockExecuteReturning() throws Exception {
        CountDownLatch listenerEntered = new CountDownLatch(1);
        CountDownLatch releaseListener = new CountDownLatch(1);
        AtomicReference<Thread> listenerThread = new AtomicReference<>();
        AtomicReference<Thread> callerThread = new AtomicReference<>();
        ExecutionListener blockingListener = new ExecutionListener() {
            @Override
            public void workflowStarted(String executionId) {
                listenerThread.set(Thread.currentThread());
                listenerEntered.countDown();
                awaitQuietly(releaseListener);
            }
        };
        Operator operator = new Operator() {
            @OpExecute
            public String execute() {
                return "ok";
            }
        };
        Dag dag = Dag.builder().node(node("node", operator)).build();

        try (DagEngine engine = DagEngine.builder().listener(blockingListener).build()) {
            AtomicReference<ExecutionHandle> handleRef = new AtomicReference<>();
            CountDownLatch executeReturned = new CountDownLatch(1);
            Thread caller = new Thread(() -> {
                callerThread.set(Thread.currentThread());
                handleRef.set(engine.execute(dag));
                executeReturned.countDown();
            });
            caller.setDaemon(true);
            caller.start();
            try {
                assertTrue(listenerEntered.await(5, TimeUnit.SECONDS));
                assertTrue(executeReturned.await(5, TimeUnit.SECONDS),
                        "execute must return without waiting for a blocking listener");
                assertFalse(handleRef.get().future().isDone());
                assertNotEquals(callerThread.get(), listenerThread.get(),
                        "listener callbacks must not run on the execute() caller thread");
            } finally {
                releaseListener.countDown();
                caller.join(5000);
            }

            ExecutionResult result = handleRef.get().future().get(5, TimeUnit.SECONDS);
            assertEquals(Status.SUCCEEDED, result.status());
            assertEquals("ok", result.output("node", String.class));
        } finally {
            releaseListener.countDown();
        }
    }

    @Test
    void cancelFromWorkflowStartedCallbackKeepsEventOrderForEveryListener() throws Exception {
        List<String> cancellerEvents = Collections.synchronizedList(new ArrayList<>());
        List<String> observerEvents = Collections.synchronizedList(new ArrayList<>());
        CountDownLatch handleAvailable = new CountDownLatch(1);
        AtomicReference<ExecutionHandle> handleRef = new AtomicReference<>();
        AtomicInteger operatorCalls = new AtomicInteger();
        Operator operator = new Operator() {
            @OpExecute
            public String execute() {
                operatorCalls.incrementAndGet();
                return "ok";
            }
        };
        ExecutionListener canceller = new RecordingEventsListener(cancellerEvents) {
            @Override
            public void workflowStarted(String executionId) {
                super.workflowStarted(executionId);
                awaitQuietly(handleAvailable);
                handleRef.get().cancel();
            }
        };
        ExecutionListener observer = new RecordingEventsListener(observerEvents);
        Dag dag = Dag.builder().node(node("node", operator)).build();

        try (DagEngine engine = DagEngine.builder().listeners(canceller, observer).build()) {
            AtomicReference<ExecutionHandle> executeHandle = new AtomicReference<>();
            CountDownLatch executeReturned = new CountDownLatch(1);
            Thread caller = executeOnCallerThread(engine, dag, executeHandle, executeReturned);
            try {
                assertTrue(executeReturned.await(5, TimeUnit.SECONDS));
                handleRef.set(executeHandle.get());
                handleAvailable.countDown();

                ExecutionResult result = handleRef.get().future().get(5, TimeUnit.SECONDS);
                List<String> expected = List.of(
                        "workflowStarted",
                        "nodeStarted:node",
                        "nodeCancelled:node",
                        "workflowFinished");
                assertEquals(expected, cancellerEvents);
                assertEquals(expected, observerEvents);
                assertEquals(Status.CANCELLED, result.status());
                assertEquals(0, operatorCalls.get(), "cancelled node logic must not run");
            } finally {
                handleAvailable.countDown();
                caller.join(5000);
            }
        }
    }

    @Test
    void cancelFromNodeStartedCallbackKeepsEventOrderForEveryListener() throws Exception {
        List<String> cancellerEvents = Collections.synchronizedList(new ArrayList<>());
        List<String> observerEvents = Collections.synchronizedList(new ArrayList<>());
        CountDownLatch handleAvailable = new CountDownLatch(1);
        AtomicReference<ExecutionHandle> handleRef = new AtomicReference<>();
        AtomicInteger operatorCalls = new AtomicInteger();
        Operator operator = new Operator() {
            @OpExecute
            public String execute() {
                operatorCalls.incrementAndGet();
                return "ok";
            }
        };
        ExecutionListener canceller = new RecordingEventsListener(cancellerEvents) {
            @Override
            public void nodeStarted(String executionId, String nodeId) {
                super.nodeStarted(executionId, nodeId);
                awaitQuietly(handleAvailable);
                handleRef.get().cancel();
            }
        };
        ExecutionListener observer = new RecordingEventsListener(observerEvents);
        Dag dag = Dag.builder().node(node("node", operator)).build();

        try (DagEngine engine = DagEngine.builder().listeners(canceller, observer).build()) {
            AtomicReference<ExecutionHandle> executeHandle = new AtomicReference<>();
            CountDownLatch executeReturned = new CountDownLatch(1);
            Thread caller = executeOnCallerThread(engine, dag, executeHandle, executeReturned);
            try {
                assertTrue(executeReturned.await(5, TimeUnit.SECONDS));
                handleRef.set(executeHandle.get());
                handleAvailable.countDown();

                ExecutionResult result = handleRef.get().future().get(5, TimeUnit.SECONDS);
                List<String> expected = List.of(
                        "workflowStarted",
                        "nodeStarted:node",
                        "nodeCancelled:node",
                        "workflowFinished");
                assertEquals(expected, cancellerEvents);
                assertEquals(expected, observerEvents);
                assertEquals(Status.CANCELLED, result.status());
                assertEquals(0, operatorCalls.get(), "cancelled node logic must not run");
            } finally {
                handleAvailable.countDown();
                caller.join(5000);
            }
        }
    }

    @Test
    void parallelExecutionKeepsPerNodeOrderingAndWorkflowBoundaries() throws Exception {
        ExecutorService executor = TestExecutors.daemonPool(4);
        try {
            CyclicBarrier barrier = new CyclicBarrier(4);
            Operator parallel = new Operator() {
                @OpExecute
                public String execute() throws Exception {
                    barrier.await(5, TimeUnit.SECONDS);
                    return "ok";
                }
            };
            Dag.Builder dagBuilder = Dag.builder();
            for (int i = 0; i < 4; i++) {
                dagBuilder.node(node("n" + i, parallel));
            }
            Dag dag = dagBuilder.build();
            RecordingListener recorder = new RecordingListener("recorder", null);

            try (DagEngine engine = DagEngine.builder().executor(executor)
                    .listener(recorder.asListener()).build()) {
                ExecutionResult result = engine.execute(dag).await();
                assertEquals(Status.SUCCEEDED, result.status());
            }

            assertEquals(10, recorder.events.size());
            assertEquals("workflowStarted", recorder.events.get(0));
            assertEquals("workflowFinished", recorder.events.get(recorder.events.size() - 1));
            for (int i = 0; i < 4; i++) {
                String nodeId = "n" + i;
                int started = recorder.events.indexOf("nodeStarted:" + nodeId);
                int succeeded = recorder.events.indexOf("nodeSucceeded:" + nodeId);
                assertTrue(started > 0, "missing nodeStarted for " + nodeId);
                assertTrue(succeeded > started,
                        "nodeStarted must precede nodeSucceeded for " + nodeId);
            }
        } finally {
            executor.shutdownNow();
        }
    }
}
