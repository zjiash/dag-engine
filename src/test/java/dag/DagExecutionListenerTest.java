package dag;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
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

    private static ExecutorService daemonPool(int threads) {
        return Executors.newFixedThreadPool(threads, runnable -> {
            Thread thread = new Thread(runnable);
            thread.setDaemon(true);
            return thread;
        });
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
        ExecutorService executor = daemonPool(2);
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
        ExecutorService executor = daemonPool(2);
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
}
