package dag;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DagFallbackTest {

    static class SeedStringOperator implements Operator {
        @OpExecute
        public String execute() {
            return "seed";
        }
    }

    static class SeedIntegerOperator implements Operator {
        @OpExecute
        public Integer execute() {
            return 7;
        }
    }

    static class FailingWithFallbackOperator implements Operator {
        final AtomicInteger primaryCalls = new AtomicInteger();
        final AtomicInteger fallbackCalls = new AtomicInteger();
        final List<Object> primaryArgs = Collections.synchronizedList(new ArrayList<>());
        final List<Object> fallbackArgs = Collections.synchronizedList(new ArrayList<>());

        @OpExecute
        public String execute(String label, Integer count) {
            primaryCalls.incrementAndGet();
            primaryArgs.add(label);
            primaryArgs.add(count);
            throw new IllegalStateException("primary-boom");
        }

        @OpFallback
        public String fallback(String label, Integer count) {
            fallbackCalls.incrementAndGet();
            fallbackArgs.add(label);
            fallbackArgs.add(count);
            return label + "#" + count + "-fallback";
        }
    }

    static class PrefixOperator implements Operator {
        @OpExecute
        public String execute(String value) {
            return "downstream:" + value;
        }
    }

    static class HealthyWithFallbackOperator implements Operator {
        final AtomicInteger fallbackCalls = new AtomicInteger();

        @OpExecute
        public String execute() {
            return "main";
        }

        @OpFallback
        public String fallback() {
            fallbackCalls.incrementAndGet();
            return "fallback";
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
                return "released";
            } catch (InterruptedException e) {
                interrupted.countDown();
                return "late";
            }
        }
    }

    static class FailingFallbackOperator implements Operator {
        final IllegalStateException primaryFailure = new IllegalStateException("primary-boom");
        final IllegalStateException fallbackFailure = new IllegalStateException("fallback-boom");
        final AtomicInteger primaryCalls = new AtomicInteger();
        final AtomicInteger fallbackCalls = new AtomicInteger();
        private final CountDownLatch fallbackAfter;

        FailingFallbackOperator(CountDownLatch fallbackAfter) {
            this.fallbackAfter = fallbackAfter;
        }

        @OpExecute
        public String execute() throws InterruptedException {
            primaryCalls.incrementAndGet();
            throw primaryFailure;
        }

        @OpFallback
        public String fallback() throws InterruptedException {
            fallbackCalls.incrementAndGet();
            fallbackAfter.await(5, TimeUnit.SECONDS);
            throw fallbackFailure;
        }
    }

    static class NeverRunsOperator implements Operator {
        final AtomicInteger calls = new AtomicInteger();

        @OpExecute
        public String execute(String input) {
            calls.incrementAndGet();
            return input;
        }
    }

    static class PlainFailingOperator implements Operator {
        final IllegalStateException failure = new IllegalStateException("boom");

        @OpExecute
        public String execute() {
            throw failure;
        }
    }

    static class MultiCallFailingOperator implements Operator {
        final IllegalStateException primaryFailure = new IllegalStateException("primary-boom");
        final IllegalStateException fallbackFailure = new IllegalStateException("fallback-boom");
        final AtomicInteger primaryCalls = new AtomicInteger();
        final AtomicInteger fallbackCalls = new AtomicInteger();

        @OpExecute
        public String execute() {
            primaryCalls.incrementAndGet();
            throw primaryFailure;
        }

        @OpFallback
        public String fallback() {
            fallbackCalls.incrementAndGet();
            throw fallbackFailure;
        }
    }

    private static Node node(String id, Operator operator) {
        return Node.builder().id(id).operator(operator).build();
    }

    @Test
    void primaryFailureInvokesFallbackOnceWithSameArgumentsAndMarksNodeSucceeded() throws Exception {
        Node label = node("label", new SeedStringOperator());
        Node count = node("count", new SeedIntegerOperator());
        FailingWithFallbackOperator operator = new FailingWithFallbackOperator();
        Node target = node("target", operator);
        Dag dag = Dag.builder()
                .nodes(label, count, target)
                .edges(Edge.from(label).to(target), Edge.from(count).to(target))
                .build();

        ExecutionResult result = DagEngine.builder().build().execute(dag).await();

        assertEquals(Status.SUCCEEDED, result.status());
        assertEquals(Status.SUCCEEDED, result.nodeStatus("target"));
        assertEquals("seed#7-fallback", result.output("target", String.class));
        assertTrue(result.usedFallback("target"));
        assertEquals(1, operator.primaryCalls.get());
        assertEquals(1, operator.fallbackCalls.get());
        assertEquals(List.of("seed", 7), operator.primaryArgs);
        assertEquals(List.of("seed", 7), operator.fallbackArgs);
    }

    @Test
    void fallbackOutputIsUsedByDownstreamNodes() throws Exception {
        Node label = node("label", new SeedStringOperator());
        Node count = node("count", new SeedIntegerOperator());
        Node target = node("target", new FailingWithFallbackOperator());
        Node downstream = node("downstream", new PrefixOperator());
        Dag dag = Dag.builder()
                .nodes(label, count, target, downstream)
                .edges(
                        Edge.from(label).to(target),
                        Edge.from(count).to(target),
                        Edge.from(target).to(downstream))
                .build();

        ExecutionResult result = DagEngine.builder().build().execute(dag).await();

        assertEquals(Status.SUCCEEDED, result.status());
        assertEquals(Status.SUCCEEDED, result.nodeStatus("target"));
        assertEquals(Status.SUCCEEDED, result.nodeStatus("downstream"));
        assertEquals("downstream:seed#7-fallback",
                result.output("downstream", String.class));
        assertTrue(result.usedFallback("target"));
        assertFalse(result.usedFallback("downstream"));
        assertFalse(result.usedFallback("label"));
        assertFalse(result.usedFallback("count"));
    }

    @Test
    void primarySuccessDoesNotInvokeFallbackAndMarksNoFallback() throws Exception {
        HealthyWithFallbackOperator operator = new HealthyWithFallbackOperator();
        Node node = node("node", operator);
        Dag dag = Dag.builder().node(node).build();

        ExecutionResult result = DagEngine.builder().build().execute(dag).await();

        assertEquals(Status.SUCCEEDED, result.status());
        assertEquals("main", result.output("node", String.class));
        assertEquals(0, operator.fallbackCalls.get());
        assertFalse(result.usedFallback("node"));
    }

    @Test
    void unknownNodeIsRejectedByUsedFallback() throws Exception {
        Node node = node("node", new HealthyWithFallbackOperator());
        Dag dag = Dag.builder().node(node).build();
        ExecutionResult result = DagEngine.builder().build().execute(dag).await();

        assertThrows(IllegalArgumentException.class, () -> result.usedFallback("missing"));
    }

    @Test
    void throwingFallbackFailsNodeAndTriggersFailFast() throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(3, runnable -> {
            Thread thread = new Thread(runnable);
            thread.setDaemon(true);
            return thread;
        });
        try {
            BlockingOperator blocking = new BlockingOperator();
            FailingFallbackOperator failing = new FailingFallbackOperator(blocking.started);
            NeverRunsOperator pending = new NeverRunsOperator();
            Node blockingNode = node("blocking", blocking);
            Node failingNode = node("failing", failing);
            Node pendingNode = node("pending", pending);
            Dag dag = Dag.builder()
                    .nodes(blockingNode, failingNode, pendingNode)
                    .edge(Edge.from(failingNode).to(pendingNode))
                    .build();

            ExecutionResult result = DagEngine.builder().executor(executor).build()
                    .execute(dag).await();

            assertEquals(Status.FAILED, result.status());
            assertEquals(Status.FAILED, result.nodeStatus("failing"));
            assertEquals(Status.CANCELLED, result.nodeStatus("blocking"));
            assertEquals(Status.CANCELLED, result.nodeStatus("pending"));
            assertEquals(Optional.of("failing"), result.failedNodeId());
            assertSame(failing.fallbackFailure, result.failure().orElseThrow());
            assertEquals(1, failing.primaryCalls.get());
            assertEquals(1, failing.fallbackCalls.get());
            assertTrue(result.usedFallback("failing"));
            assertTrue(blocking.interrupted.await(5, TimeUnit.SECONDS),
                    "RUNNING node thread must receive an interrupt on fail-fast");
            assertEquals(0, pending.calls.get(), "PENDING node must never be dispatched");
            assertThrows(IllegalStateException.class,
                    () -> result.output("pending", String.class));
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void primaryFailureWithoutFallbackFailsNodeAndTriggersFailFast() throws Exception {
        PlainFailingOperator failing = new PlainFailingOperator();
        NeverRunsOperator pending = new NeverRunsOperator();
        Node failingNode = node("failing", failing);
        Node pendingNode = node("pending", pending);
        Dag dag = Dag.builder()
                .nodes(failingNode, pendingNode)
                .edge(Edge.from(failingNode).to(pendingNode))
                .build();

        ExecutionResult result = DagEngine.builder().build().execute(dag).await();

        assertEquals(Status.FAILED, result.status());
        assertEquals(Status.FAILED, result.nodeStatus("failing"));
        assertEquals(Status.CANCELLED, result.nodeStatus("pending"));
        assertEquals(Optional.of("failing"), result.failedNodeId());
        assertSame(failing.failure, result.failure().orElseThrow());
        assertFalse(result.usedFallback("failing"));
        assertEquals(0, pending.calls.get());
    }

    @Test
    void noAutomaticRetryInvokesPrimaryAndFallbackOnlyOnce() throws Exception {
        MultiCallFailingOperator operator = new MultiCallFailingOperator();
        Node node = node("node", operator);
        Dag dag = Dag.builder().node(node).build();

        ExecutionResult result = DagEngine.builder().build().execute(dag).await();

        assertEquals(Status.FAILED, result.status());
        assertEquals(Status.FAILED, result.nodeStatus("node"));
        assertSame(operator.fallbackFailure, result.failure().orElseThrow());
        assertEquals(1, operator.primaryCalls.get(), "primary must not be retried");
        assertEquals(1, operator.fallbackCalls.get(), "fallback must be invoked only once");
        assertTrue(result.usedFallback("node"));
    }
}
