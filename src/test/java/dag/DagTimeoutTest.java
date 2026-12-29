package dag;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DagTimeoutTest {

    static class ConstantOperator implements Operator {
        @OpExecute
        public String execute() {
            return "ok";
        }
    }

    static class InterruptibleBlockingOperator implements Operator {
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
                throw e;
            }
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

    static class PrefixOperator implements Operator {
        @OpExecute
        public String execute(String value) {
            return "downstream:" + value;
        }
    }

    static class BlockingPrimaryWithFallbackOperator implements Operator {
        final CountDownLatch started = new CountDownLatch(1);
        final CountDownLatch interrupted = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        final AtomicInteger primaryCalls = new AtomicInteger();
        final AtomicInteger fallbackCalls = new AtomicInteger();
        final List<Object> fallbackArgs = Collections.synchronizedList(new ArrayList<>());

        @OpExecute
        public String execute(String label, Integer count) throws InterruptedException {
            primaryCalls.incrementAndGet();
            started.countDown();
            try {
                release.await();
                return "primary-late";
            } catch (InterruptedException e) {
                interrupted.countDown();
                throw e;
            }
        }

        @OpFallback
        public String fallback(String label, Integer count) {
            fallbackCalls.incrementAndGet();
            fallbackArgs.add(label);
            fallbackArgs.add(count);
            return label + "#" + count + "-fallback";
        }
    }

    static class IndependentBudgetOperator implements Operator {
        private final Duration fallbackHold;
        private final CountDownLatch primaryRelease = new CountDownLatch(1);
        private final CountDownLatch probe = new CountDownLatch(1);
        final CountDownLatch fallbackStarted = new CountDownLatch(1);
        final CountDownLatch fallbackInterrupted = new CountDownLatch(1);

        IndependentBudgetOperator(Duration fallbackHold) {
            this.fallbackHold = fallbackHold;
        }

        @OpExecute
        public String execute() throws InterruptedException {
            primaryRelease.await();
            return "primary-late";
        }

        @OpFallback
        public String fallback() throws InterruptedException {
            fallbackStarted.countDown();
            try {
                // Hold for part of this attempt's own budget; a budget wrongly consumed by the
                // timed-out primary would interrupt the fallback long before this elapses.
                probe.await(fallbackHold.toNanos(), TimeUnit.NANOSECONDS);
            } catch (InterruptedException e) {
                fallbackInterrupted.countDown();
                throw e;
            }
            return "fallback-ok";
        }
    }

    static class ThrowingPrimaryBlockingFallbackOperator implements Operator {
        final CountDownLatch fallbackStarted = new CountDownLatch(1);
        final CountDownLatch fallbackInterrupted = new CountDownLatch(1);
        final CountDownLatch fallbackRelease = new CountDownLatch(1);
        final AtomicInteger fallbackCalls = new AtomicInteger();
        private final CountDownLatch otherStarted;

        ThrowingPrimaryBlockingFallbackOperator(CountDownLatch otherStarted) {
            this.otherStarted = otherStarted;
        }

        @OpExecute
        public String execute() {
            throw new IllegalStateException("primary-boom");
        }

        @OpFallback
        public String fallback() throws InterruptedException {
            fallbackCalls.incrementAndGet();
            otherStarted.await(5, TimeUnit.SECONDS);
            fallbackStarted.countDown();
            try {
                fallbackRelease.await();
                return "fallback-late";
            } catch (InterruptedException e) {
                fallbackInterrupted.countDown();
                throw e;
            }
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

    static class StubbornReturnOperator implements Operator {
        final CountDownLatch interrupted = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        final CountDownLatch lateFinished = new CountDownLatch(1);

        @OpExecute
        public String execute() {
            while (true) {
                try {
                    release.await();
                    break;
                } catch (InterruptedException e) {
                    interrupted.countDown();
                }
            }
            try {
                return "late-result";
            } finally {
                lateFinished.countDown();
            }
        }
    }

    static class StubbornThrowingPrimaryWithFallbackOperator implements Operator {
        final CountDownLatch interrupted = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        final CountDownLatch lateFinished = new CountDownLatch(1);
        final IllegalStateException lateFailure = new IllegalStateException("late-boom");
        final AtomicInteger fallbackCalls = new AtomicInteger();

        @OpExecute
        public String execute() {
            while (true) {
                try {
                    release.await();
                    break;
                } catch (InterruptedException e) {
                    interrupted.countDown();
                }
            }
            try {
                throw lateFailure;
            } finally {
                lateFinished.countDown();
            }
        }

        @OpFallback
        public String fallback() {
            fallbackCalls.incrementAndGet();
            return "fallback-value";
        }
    }

    static class ThrowingPrimaryStubbornFallbackOperator implements Operator {
        final CountDownLatch interrupted = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        final CountDownLatch lateFinished = new CountDownLatch(1);

        @OpExecute
        public String execute() {
            throw new IllegalStateException("primary-boom");
        }

        @OpFallback
        public String fallback() {
            while (true) {
                try {
                    release.await();
                    break;
                } catch (InterruptedException e) {
                    interrupted.countDown();
                }
            }
            try {
                return "late-fallback-result";
            } finally {
                lateFinished.countDown();
            }
        }
    }

    static class StubbornPrimaryWithFallbackOperator implements Operator {
        final CountDownLatch primaryFirstInterrupt = new CountDownLatch(1);
        final CountDownLatch primarySecondInterrupt = new CountDownLatch(1);
        final CountDownLatch fallbackStarted = new CountDownLatch(1);
        final CountDownLatch primaryRelease = new CountDownLatch(1);
        final CountDownLatch fallbackRelease = new CountDownLatch(1);
        final CountDownLatch lateFinished = new CountDownLatch(1);
        private final AtomicInteger primaryInterrupts = new AtomicInteger();

        @OpExecute
        public String execute() {
            while (true) {
                try {
                    primaryRelease.await();
                    break;
                } catch (InterruptedException e) {
                    if (primaryInterrupts.incrementAndGet() == 1) {
                        primaryFirstInterrupt.countDown();
                    } else {
                        primarySecondInterrupt.countDown();
                    }
                }
            }
            try {
                return "late-primary";
            } finally {
                lateFinished.countDown();
            }
        }

        @OpFallback
        public String fallback() throws InterruptedException {
            fallbackStarted.countDown();
            fallbackRelease.await();
            return "fallback-value";
        }
    }

    static class FailingAfterLatchesOperator implements Operator {
        final IllegalStateException failure = new IllegalStateException("fail-fast");
        private final CountDownLatch first;
        private final CountDownLatch second;

        FailingAfterLatchesOperator(CountDownLatch first, CountDownLatch second) {
            this.first = first;
            this.second = second;
        }

        @OpExecute
        public String execute() throws InterruptedException {
            first.await(5, TimeUnit.SECONDS);
            second.await(5, TimeUnit.SECONDS);
            throw failure;
        }
    }

    @Test
    void nodeTimeoutIsOptionalAndPreservedByBuild() {
        Duration configured = Duration.ofMillis(150);
        Node untimed = Node.builder().id("untimed").operator(new ConstantOperator()).build();
        Node timed = Node.builder().id("timed").operator(new ConstantOperator())
                .timeout(configured).build();

        assertTrue(untimed.timeout().isEmpty());
        assertEquals(Optional.of(configured), timed.timeout());

        Dag dag = Dag.builder().nodes(untimed, timed).build();
        assertEquals(Optional.of(configured), dag.nodes().get(1).timeout());
    }

    @Test
    void nodeWithoutTimeoutRunsUntilItCompletes() throws Exception {
        InterruptibleBlockingOperator blocking = new InterruptibleBlockingOperator();
        Node node = Node.builder().id("blocking").operator(blocking).build();
        Dag dag = Dag.builder().node(node).build();

        try (DagEngine engine = DagEngine.builder().build()) {
            ExecutionHandle handle = engine.execute(dag);
            assertTrue(blocking.started.await(5, TimeUnit.SECONDS));
            assertEquals(Status.RUNNING, handle.status());
            assertFalse(handle.future().isDone());

            blocking.release.countDown();
            ExecutionResult result = handle.future().get(5, TimeUnit.SECONDS);
            assertEquals(Status.SUCCEEDED, result.status());
            assertEquals(Status.SUCCEEDED, result.nodeStatus("blocking"));
            assertEquals("released", result.output("blocking", String.class));
        }
    }

    @Test
    void mainLogicTimeoutInterruptsExecutionThreadAndFailsNodeWithFailFast() throws Exception {
        Duration timeout = Duration.ofMillis(150);
        InterruptibleBlockingOperator blocking = new InterruptibleBlockingOperator();
        NeverRunsOperator pending = new NeverRunsOperator();
        Node timedNode = Node.builder().id("timed").operator(blocking).timeout(timeout).build();
        Node pendingNode = Node.builder().id("pending").operator(pending).build();
        Dag dag = Dag.builder()
                .nodes(timedNode, pendingNode)
                .edge(Edge.from(timedNode).to(pendingNode))
                .build();

        try (DagEngine engine = DagEngine.builder().build()) {
            ExecutionResult result = engine.execute(dag).future().get(5, TimeUnit.SECONDS);

            assertEquals(Status.FAILED, result.status());
            assertEquals(Status.FAILED, result.nodeStatus("timed"));
            assertEquals(Status.CANCELLED, result.nodeStatus("pending"));
            assertEquals(Optional.of("timed"), result.failedNodeId());
            assertTrue(result.failure().orElseThrow() instanceof TimeoutException,
                    "failure must be a TimeoutException, was " + result.failure());
            assertTrue(blocking.interrupted.await(5, TimeUnit.SECONDS),
                    "timed-out execution thread must receive an interrupt");
            assertFalse(result.usedFallback("timed"));
            assertEquals(0, pending.calls.get(),
                    "successor of a timed-out node must never be dispatched");
            assertThrows(IllegalStateException.class, () -> result.output("timed", String.class));
            assertThrows(IllegalStateException.class, () -> result.output("pending", String.class));
        } finally {
            blocking.release.countDown();
        }
    }

    @Test
    void mainLogicTimeoutInvokesFallbackWithSameArgsAndDownstreamUsesItsOutput()
            throws Exception {
        Duration timeout = Duration.ofMillis(150);
        Node label = Node.builder().id("label").operator(new SeedStringOperator()).build();
        Node count = Node.builder().id("count").operator(new SeedIntegerOperator()).build();
        BlockingPrimaryWithFallbackOperator operator = new BlockingPrimaryWithFallbackOperator();
        Node target = Node.builder().id("target").operator(operator).timeout(timeout).build();
        Node downstream = Node.builder().id("downstream").operator(new PrefixOperator()).build();
        Dag dag = Dag.builder()
                .nodes(label, count, target, downstream)
                .edges(
                        Edge.from(label).to(target),
                        Edge.from(count).to(target),
                        Edge.from(target).to(downstream))
                .build();

        try (DagEngine engine = DagEngine.builder().build()) {
            ExecutionResult result = engine.execute(dag).future().get(5, TimeUnit.SECONDS);

            assertEquals(Status.SUCCEEDED, result.status());
            assertEquals(Status.SUCCEEDED, result.nodeStatus("target"));
            assertEquals(Status.SUCCEEDED, result.nodeStatus("downstream"));
            assertTrue(result.usedFallback("target"));
            assertFalse(result.usedFallback("downstream"));
            assertEquals("seed#7-fallback", result.output("target", String.class));
            assertEquals("downstream:seed#7-fallback",
                    result.output("downstream", String.class));
            assertTrue(operator.interrupted.await(5, TimeUnit.SECONDS),
                    "timed-out primary thread must receive an interrupt");
            assertEquals(1, operator.primaryCalls.get());
            assertEquals(1, operator.fallbackCalls.get());
            assertEquals(List.of("seed", 7), operator.fallbackArgs);
        } finally {
            operator.release.countDown();
        }
    }

    @Test
    void mainAndFallbackEachGetTheirOwnFullTimeoutBudget() throws Exception {
        Duration timeout = Duration.ofMillis(200);
        IndependentBudgetOperator operator = new IndependentBudgetOperator(Duration.ofMillis(100));
        Node node = Node.builder().id("node").operator(operator).timeout(timeout).build();
        Dag dag = Dag.builder().node(node).build();

        try (DagEngine engine = DagEngine.builder().build()) {
            ExecutionResult result = engine.execute(dag).future().get(5, TimeUnit.SECONDS);

            assertEquals(Status.SUCCEEDED, result.status(),
                    "fallback must succeed within its own full timeout budget");
            assertEquals(Status.SUCCEEDED, result.nodeStatus("node"));
            assertEquals("fallback-ok", result.output("node", String.class));
            assertTrue(result.usedFallback("node"));
            assertTrue(operator.fallbackStarted.await(5, TimeUnit.SECONDS));
            assertEquals(1, operator.fallbackInterrupted.getCount(),
                    "fallback must not be interrupted while within its own budget");
        }
    }

    @Test
    void fallbackTimeoutFailsNodeAndTriggersFailFast() throws Exception {
        Duration timeout = Duration.ofMillis(150);
        ExecutorService executor = TestExecutors.daemonPool(2);
        InterruptibleBlockingOperator other = new InterruptibleBlockingOperator();
        ThrowingPrimaryBlockingFallbackOperator failing =
                new ThrowingPrimaryBlockingFallbackOperator(other.started);
        NeverRunsOperator pending = new NeverRunsOperator();
        try {
            Node failingNode = Node.builder().id("failing").operator(failing)
                    .timeout(timeout).build();
            Node otherNode = Node.builder().id("other").operator(other).build();
            Node pendingNode = Node.builder().id("pending").operator(pending).build();
            Dag dag = Dag.builder()
                    .nodes(failingNode, otherNode, pendingNode)
                    .edge(Edge.from(failingNode).to(pendingNode))
                    .build();

            try (DagEngine engine = DagEngine.builder().executor(executor).build()) {
                ExecutionResult result = engine.execute(dag).future().get(5, TimeUnit.SECONDS);

                assertEquals(Status.FAILED, result.status());
                assertEquals(Status.FAILED, result.nodeStatus("failing"));
                assertEquals(Status.CANCELLED, result.nodeStatus("other"));
                assertEquals(Status.CANCELLED, result.nodeStatus("pending"));
                assertEquals(Optional.of("failing"), result.failedNodeId());
                assertTrue(result.failure().orElseThrow() instanceof TimeoutException,
                        "failure must be a fallback TimeoutException, was " + result.failure());
                assertTrue(result.usedFallback("failing"));
                assertEquals(0, failing.fallbackStarted.getCount(),
                        "fallback must have started before timing out");
                assertTrue(failing.fallbackInterrupted.await(5, TimeUnit.SECONDS),
                        "timed-out fallback thread must receive an interrupt");
                assertTrue(other.interrupted.await(5, TimeUnit.SECONDS),
                        "RUNNING node thread must receive an interrupt on fail-fast");
                assertEquals(1, failing.fallbackCalls.get());
                assertEquals(0, pending.calls.get(), "PENDING node must never be dispatched");
                assertThrows(IllegalStateException.class,
                        () -> result.output("failing", String.class));
            }
        } finally {
            other.release.countDown();
            failing.fallbackRelease.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    void nodeCompletingWithinTimeoutSucceedsWithoutInvokingFallback() throws Exception {
        HealthyWithFallbackOperator operator = new HealthyWithFallbackOperator();
        Node node = Node.builder().id("node").operator(operator)
                .timeout(Duration.ofMillis(150)).build();
        Dag dag = Dag.builder().node(node).build();

        try (DagEngine engine = DagEngine.builder().build()) {
            ExecutionResult result = engine.execute(dag).future().get(5, TimeUnit.SECONDS);

            assertEquals(Status.SUCCEEDED, result.status());
            assertEquals(Status.SUCCEEDED, result.nodeStatus("node"));
            assertEquals("main", result.output("node", String.class));
            assertFalse(result.usedFallback("node"));
            assertEquals(0, operator.fallbackCalls.get());
        }
    }

    @Test
    void lateReturnAfterTimeoutIsIgnored() throws Exception {
        StubbornReturnOperator stubborn = new StubbornReturnOperator();
        Node node = Node.builder().id("node").operator(stubborn)
                .timeout(Duration.ofMillis(120)).build();
        Dag dag = Dag.builder().node(node).build();

        try (DagEngine engine = DagEngine.builder().build()) {
            ExecutionHandle handle = engine.execute(dag);
            ExecutionResult result = handle.future().get(5, TimeUnit.SECONDS);
            assertTrue(stubborn.interrupted.await(5, TimeUnit.SECONDS),
                    "timed-out attempt must receive an interrupt");
            assertEquals(Status.FAILED, handle.status());
            assertEquals(Status.FAILED, result.status());
            assertEquals(Status.FAILED, result.nodeStatus("node"));
            assertEquals(Optional.of("node"), result.failedNodeId());
            assertTrue(result.failure().orElseThrow() instanceof TimeoutException);
            assertThrows(IllegalStateException.class, () -> result.output("node", String.class));

            stubborn.release.countDown();
            assertTrue(stubborn.lateFinished.await(5, TimeUnit.SECONDS));

            assertEquals(Status.FAILED, handle.status());
            assertEquals(Status.FAILED, result.status());
            assertEquals(Status.FAILED, result.nodeStatus("node"));
            assertEquals(Optional.of("node"), result.failedNodeId());
            assertTrue(result.failure().orElseThrow() instanceof TimeoutException);
            assertThrows(IllegalStateException.class, () -> result.output("node", String.class));
        } finally {
            stubborn.release.countDown();
        }
    }

    @Test
    void lateExceptionAfterPrimaryTimeoutDoesNotOverwriteFallbackSuccess() throws Exception {
        StubbornThrowingPrimaryWithFallbackOperator operator =
                new StubbornThrowingPrimaryWithFallbackOperator();
        Node node = Node.builder().id("node").operator(operator)
                .timeout(Duration.ofMillis(120)).build();
        Dag dag = Dag.builder().node(node).build();

        try (DagEngine engine = DagEngine.builder().build()) {
            ExecutionResult result = engine.execute(dag).future().get(5, TimeUnit.SECONDS);
            assertTrue(operator.interrupted.await(5, TimeUnit.SECONDS),
                    "timed-out primary attempt must receive an interrupt");
            assertEquals(Status.SUCCEEDED, result.status());
            assertEquals(Status.SUCCEEDED, result.nodeStatus("node"));
            assertEquals("fallback-value", result.output("node", String.class));
            assertTrue(result.usedFallback("node"));
            assertTrue(result.failure().isEmpty());
            assertEquals(1, operator.fallbackCalls.get());

            operator.release.countDown();
            assertTrue(operator.lateFinished.await(5, TimeUnit.SECONDS));

            assertEquals(Status.SUCCEEDED, result.status());
            assertEquals(Status.SUCCEEDED, result.nodeStatus("node"));
            assertEquals("fallback-value", result.output("node", String.class));
            assertTrue(result.usedFallback("node"));
            assertTrue(result.failure().isEmpty());
            assertEquals(1, operator.fallbackCalls.get());
        } finally {
            operator.release.countDown();
        }
    }

    @Test
    void lateFallbackResultAfterFallbackTimeoutIsIgnored() throws Exception {
        ThrowingPrimaryStubbornFallbackOperator operator =
                new ThrowingPrimaryStubbornFallbackOperator();
        Node node = Node.builder().id("node").operator(operator)
                .timeout(Duration.ofMillis(120)).build();
        Dag dag = Dag.builder().node(node).build();

        try (DagEngine engine = DagEngine.builder().build()) {
            ExecutionResult result = engine.execute(dag).future().get(5, TimeUnit.SECONDS);
            assertTrue(operator.interrupted.await(5, TimeUnit.SECONDS),
                    "timed-out fallback attempt must receive an interrupt");
            assertEquals(Status.FAILED, result.status());
            assertEquals(Status.FAILED, result.nodeStatus("node"));
            assertEquals(Optional.of("node"), result.failedNodeId());
            assertTrue(result.failure().orElseThrow() instanceof TimeoutException);
            assertTrue(result.usedFallback("node"));
            assertThrows(IllegalStateException.class, () -> result.output("node", String.class));

            operator.release.countDown();
            assertTrue(operator.lateFinished.await(5, TimeUnit.SECONDS));

            assertEquals(Status.FAILED, result.status());
            assertEquals(Status.FAILED, result.nodeStatus("node"));
            assertTrue(result.failure().orElseThrow() instanceof TimeoutException);
            assertThrows(IllegalStateException.class, () -> result.output("node", String.class));
        } finally {
            operator.release.countDown();
        }
    }

    @Test
    void cancelInterruptsAbandonedTimedOutAttemptAndDiscardsItsLateResult() throws Exception {
        StubbornPrimaryWithFallbackOperator operator = new StubbornPrimaryWithFallbackOperator();
        Node node = Node.builder().id("node").operator(operator)
                .timeout(Duration.ofMillis(120)).build();
        Dag dag = Dag.builder().node(node).build();

        try (DagEngine engine = DagEngine.builder().build()) {
            ExecutionHandle handle = engine.execute(dag);
            try {
                assertTrue(operator.fallbackStarted.await(5, TimeUnit.SECONDS));
                assertTrue(operator.primaryFirstInterrupt.await(5, TimeUnit.SECONDS));
                assertEquals(Status.RUNNING, handle.status());

                handle.cancel();

                ExecutionResult result = handle.future().get(5, TimeUnit.SECONDS);
                assertEquals(Status.CANCELLED, handle.status());
                assertEquals(Status.CANCELLED, result.status());
                assertEquals(Status.CANCELLED, result.nodeStatus("node"));
                assertTrue(operator.primarySecondInterrupt.await(5, TimeUnit.SECONDS),
                        "abandoned timed-out primary attempt must be interrupted on cancel");
            } finally {
                operator.primaryRelease.countDown();
                operator.fallbackRelease.countDown();
            }
            assertTrue(operator.lateFinished.await(5, TimeUnit.SECONDS));
            assertThrows(IllegalStateException.class,
                    () -> handle.await().output("node", String.class));
        }
    }

    @Test
    void failFastInterruptsAbandonedTimedOutAttemptAndDiscardsItsLateResult() throws Exception {
        ExecutorService executor = TestExecutors.daemonPool(3);
        try {
            StubbornPrimaryWithFallbackOperator operator = new StubbornPrimaryWithFallbackOperator();
            FailingAfterLatchesOperator failing = new FailingAfterLatchesOperator(
                    operator.primaryFirstInterrupt, operator.fallbackStarted);
            Node node = Node.builder().id("node").operator(operator)
                    .timeout(Duration.ofMillis(120)).build();
            Node failingNode = Node.builder().id("failing").operator(failing).build();
            Dag dag = Dag.builder().nodes(node, failingNode).build();

            try (DagEngine engine = DagEngine.builder().executor(executor).build()) {
                ExecutionHandle handle = engine.execute(dag);
                try {
                    assertTrue(operator.primaryFirstInterrupt.await(5, TimeUnit.SECONDS));
                    ExecutionResult result = handle.future().get(5, TimeUnit.SECONDS);

                    assertEquals(Status.FAILED, result.status());
                    assertEquals(Optional.of("failing"), result.failedNodeId());
                    assertSame(failing.failure, result.failure().orElseThrow());
                    assertEquals(Status.CANCELLED, result.nodeStatus("node"));
                    assertTrue(operator.primarySecondInterrupt.await(5, TimeUnit.SECONDS),
                            "abandoned timed-out primary attempt must be interrupted on fail-fast");
                } finally {
                    operator.primaryRelease.countDown();
                    operator.fallbackRelease.countDown();
                }
                assertTrue(operator.lateFinished.await(5, TimeUnit.SECONDS));
                ExecutionResult result = handle.await();
                assertEquals(Status.CANCELLED, result.nodeStatus("node"));
                assertThrows(IllegalStateException.class,
                        () -> result.output("node", String.class));
            }
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void cancelInterruptsRunningNodeWithTimeout() throws Exception {
        InterruptibleBlockingOperator blocking = new InterruptibleBlockingOperator();
        Node node = Node.builder().id("node").operator(blocking)
                .timeout(Duration.ofSeconds(30)).build();
        Dag dag = Dag.builder().node(node).build();

        try (DagEngine engine = DagEngine.builder().build()) {
            ExecutionHandle handle = engine.execute(dag);
            assertTrue(blocking.started.await(5, TimeUnit.SECONDS));
            handle.cancel();

            ExecutionResult result = handle.future().get(5, TimeUnit.SECONDS);
            assertEquals(Status.CANCELLED, handle.status());
            assertEquals(Status.CANCELLED, result.status());
            assertEquals(Status.CANCELLED, result.nodeStatus("node"));
            assertTrue(blocking.interrupted.await(5, TimeUnit.SECONDS),
                    "RUNNING timed node thread must receive an interrupt on cancel");
            assertTrue(result.failedNodeId().isEmpty());
            assertTrue(result.failure().isEmpty());
            assertThrows(IllegalStateException.class, () -> result.output("node", String.class));
        } finally {
            blocking.release.countDown();
        }
    }
}
