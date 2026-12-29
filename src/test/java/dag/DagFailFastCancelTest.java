package dag;

import org.junit.jupiter.api.Test;

import java.util.EnumSet;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DagFailFastCancelTest {

    private static ExecutorService daemonPool(int threads) {
        return Executors.newFixedThreadPool(threads, runnable -> {
            Thread thread = new Thread(runnable);
            thread.setDaemon(true);
            return thread;
        });
    }

    static class OkOperator implements Operator {
        @OpExecute
        public String execute() {
            return "kept";
        }
    }

    static class FailingOperator implements Operator {
        final IllegalStateException failure = new IllegalStateException("boom");
        private final CountDownLatch failAfter;

        FailingOperator(CountDownLatch failAfter) {
            this.failAfter = failAfter;
        }

        @OpExecute
        public String execute() throws InterruptedException {
            failAfter.await();
            throw failure;
        }
    }

    static class InterruptibleBlockingOperator implements Operator {
        final CountDownLatch started = new CountDownLatch(1);
        final CountDownLatch interrupted = new CountDownLatch(1);
        final CountDownLatch neverReleased = new CountDownLatch(1);

        @OpExecute
        public String execute(String input) throws InterruptedException {
            started.countDown();
            try {
                neverReleased.await();
                return input + "-released";
            } catch (InterruptedException e) {
                interrupted.countDown();
                return input + "-late";
            }
        }
    }

    static class BarrierFailingOperator implements Operator {
        final IllegalStateException failure;
        private final CyclicBarrier barrier;

        BarrierFailingOperator(CyclicBarrier barrier, String message) {
            this.barrier = barrier;
            this.failure = new IllegalStateException(message);
        }

        @OpExecute
        public String execute() throws Exception {
            barrier.await(5, TimeUnit.SECONDS);
            throw failure;
        }
    }

    static class CancelBlockingOperator implements Operator {
        final CountDownLatch started = new CountDownLatch(1);
        final CountDownLatch interrupted = new CountDownLatch(1);
        final CountDownLatch neverReleased = new CountDownLatch(1);

        @OpExecute
        public String execute(String input) throws InterruptedException {
            started.countDown();
            try {
                neverReleased.await();
                return input + "-released";
            } catch (InterruptedException e) {
                interrupted.countDown();
                return input + "-late";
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

    static class StubbornOperator implements Operator {
        enum LateOutcome { RETURN, THROW }

        final CountDownLatch interrupted = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        private final CountDownLatch allStarted;
        private final LateOutcome outcome;

        StubbornOperator(CountDownLatch allStarted, LateOutcome outcome) {
            this.allStarted = allStarted;
            this.outcome = outcome;
        }

        @OpExecute
        public String execute() {
            allStarted.countDown();
            boolean wasInterrupted = false;
            while (true) {
                try {
                    release.await();
                    break;
                } catch (InterruptedException e) {
                    wasInterrupted = true;
                    interrupted.countDown();
                }
            }
            if (outcome == LateOutcome.THROW) {
                throw new IllegalStateException("late-boom");
            }
            return wasInterrupted ? "late-result" : "released";
        }
    }

    static class TrackingExecutor extends ThreadPoolExecutor {
        final CountDownLatch finishedTasks;

        TrackingExecutor(int threads, int tasks) {
            super(threads, threads, 0L, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>(),
                    runnable -> {
                        Thread thread = new Thread(runnable);
                        thread.setDaemon(true);
                        return thread;
                    });
            this.finishedTasks = new CountDownLatch(tasks);
        }

        @Override
        protected void afterExecute(Runnable runnable, Throwable throwable) {
            finishedTasks.countDown();
        }
    }

    @Test
    void nodeFailureFailsFastCancelsPendingInterruptsRunningAndRecordsFailure() throws Exception {
        ExecutorService executor = daemonPool(3);
        try {
            InterruptibleBlockingOperator running = new InterruptibleBlockingOperator();
            FailingOperator failing = new FailingOperator(running.started);
            NeverRunsOperator pending = new NeverRunsOperator();

            Node okNode = Node.builder().id("ok").operator(new OkOperator()).build();
            Node runningNode = Node.builder().id("running").operator(running).build();
            Node pendingNode = Node.builder().id("pending").operator(pending).build();
            Node failingNode = Node.builder().id("failing").operator(failing).build();
            Dag dag = Dag.builder()
                    .nodes(okNode, runningNode, pendingNode, failingNode)
                    .edges(
                            Edge.from(okNode).to(runningNode),
                            Edge.from(runningNode).to(pendingNode))
                    .build();

            ExecutionHandle handle = DagEngine.builder().executor(executor).build().execute(dag);
            ExecutionResult result = handle.await();

            assertEquals(Status.FAILED, handle.status());
            assertEquals(Status.FAILED, result.status());
            assertEquals(Status.SUCCEEDED, result.nodeStatus("ok"));
            assertEquals("kept", result.output("ok", String.class));
            assertEquals(Status.FAILED, result.nodeStatus("failing"));
            assertEquals(Status.CANCELLED, result.nodeStatus("running"));
            assertEquals(Status.CANCELLED, result.nodeStatus("pending"));
            assertEquals(Optional.of("failing"), result.failedNodeId());
            assertSame(failing.failure, result.failure().orElseThrow());
            assertTrue(running.interrupted.await(5, TimeUnit.SECONDS),
                    "RUNNING node thread must receive an interrupt");
            assertEquals(0, pending.calls.get(), "PENDING node must never be dispatched");
            assertThrows(IllegalStateException.class, () -> result.output("running", String.class));
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void failFastIsImmediateWhenRunningNodeIgnoresInterruptAndDiscardsLateOutcomes() throws Exception {
        TrackingExecutor executor = new TrackingExecutor(3, 3);
        try {
            CountDownLatch allStarted = new CountDownLatch(2);
            StubbornOperator lateReturn = new StubbornOperator(
                    allStarted, StubbornOperator.LateOutcome.RETURN);
            StubbornOperator lateThrow = new StubbornOperator(
                    allStarted, StubbornOperator.LateOutcome.THROW);
            FailingOperator failing = new FailingOperator(allStarted);

            Node failingNode = Node.builder().id("failing").operator(failing).build();
            Node returnNode = Node.builder().id("lateReturn").operator(lateReturn).build();
            Node throwNode = Node.builder().id("lateThrow").operator(lateThrow).build();
            Dag dag = Dag.builder().nodes(failingNode, returnNode, throwNode).build();

            ExecutionHandle handle = DagEngine.builder().executor(executor).build().execute(dag);
            ExecutionResult result = handle.future().get(5, TimeUnit.SECONDS);

            assertEquals(Status.FAILED, handle.status());
            assertEquals(Status.FAILED, result.status());
            assertEquals(Status.FAILED, result.nodeStatus("failing"));
            assertEquals(Status.CANCELLED, result.nodeStatus("lateReturn"));
            assertEquals(Status.CANCELLED, result.nodeStatus("lateThrow"));
            assertEquals(Optional.of("failing"), result.failedNodeId());
            assertSame(failing.failure, result.failure().orElseThrow());
            assertTrue(lateReturn.interrupted.await(5, TimeUnit.SECONDS));
            assertTrue(lateThrow.interrupted.await(5, TimeUnit.SECONDS));

            lateReturn.release.countDown();
            lateThrow.release.countDown();
            assertTrue(executor.finishedTasks.await(5, TimeUnit.SECONDS),
                    "both running node tasks must finish after release");

            assertEquals(Status.FAILED, handle.status());
            assertEquals(Status.FAILED, result.status());
            assertEquals(Status.CANCELLED, result.nodeStatus("lateReturn"));
            assertEquals(Status.CANCELLED, result.nodeStatus("lateThrow"));
            assertEquals(Optional.of("failing"), result.failedNodeId());
            assertSame(failing.failure, result.failure().orElseThrow());
            assertThrows(IllegalStateException.class, () -> result.output("lateReturn", String.class));
            assertThrows(IllegalStateException.class, () -> result.output("lateThrow", String.class));
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void cancelCancelsRunningAndPendingNodesInterruptsRunningAndPreservesCompletedOutputs()
            throws Exception {
        ExecutorService executor = daemonPool(3);
        try {
            CancelBlockingOperator running = new CancelBlockingOperator();
            NeverRunsOperator pending = new NeverRunsOperator();
            Node okNode = Node.builder().id("ok").operator(new OkOperator()).build();
            Node runningNode = Node.builder().id("running").operator(running).build();
            Node pendingNode = Node.builder().id("pending").operator(pending).build();
            Dag dag = Dag.builder()
                    .nodes(okNode, runningNode, pendingNode)
                    .edges(
                            Edge.from(okNode).to(runningNode),
                            Edge.from(runningNode).to(pendingNode))
                    .build();

            ExecutionHandle handle = DagEngine.builder().executor(executor).build().execute(dag);
            assertTrue(running.started.await(5, TimeUnit.SECONDS));
            assertEquals(Status.RUNNING, handle.status());

            handle.cancel();

            ExecutionResult result = handle.future().get(5, TimeUnit.SECONDS);
            assertEquals(Status.CANCELLED, handle.status());
            assertEquals(Status.CANCELLED, result.status());
            assertEquals(Status.SUCCEEDED, result.nodeStatus("ok"));
            assertEquals("kept", result.output("ok", String.class));
            assertEquals(Status.CANCELLED, result.nodeStatus("running"));
            assertEquals(Status.CANCELLED, result.nodeStatus("pending"));
            assertTrue(result.failedNodeId().isEmpty());
            assertTrue(result.failure().isEmpty());
            assertTrue(running.interrupted.await(5, TimeUnit.SECONDS),
                    "RUNNING node thread must receive an interrupt on cancel");
            assertEquals(0, pending.calls.get(), "PENDING node must never be dispatched");
            assertThrows(IllegalStateException.class, () -> result.output("running", String.class));

            handle.cancel();
            assertEquals(Status.CANCELLED, handle.status());
            assertEquals(Status.CANCELLED, handle.await().status());
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void cancelCompletesImmediatelyEvenWhenRunningNodeIgnoresInterrupt() throws Exception {
        TrackingExecutor executor = new TrackingExecutor(1, 1);
        try {
            CountDownLatch started = new CountDownLatch(1);
            StubbornOperator stubborn = new StubbornOperator(
                    started, StubbornOperator.LateOutcome.RETURN);
            Node node = Node.builder().id("stubborn").operator(stubborn).build();
            Dag dag = Dag.builder().node(node).build();

            ExecutionHandle handle = DagEngine.builder().executor(executor).build().execute(dag);
            assertTrue(started.await(5, TimeUnit.SECONDS));
            handle.cancel();

            ExecutionResult result = handle.future().get(5, TimeUnit.SECONDS);
            assertEquals(Status.CANCELLED, handle.status());
            assertEquals(Status.CANCELLED, result.status());
            assertEquals(Status.CANCELLED, result.nodeStatus("stubborn"));
            assertTrue(stubborn.interrupted.await(5, TimeUnit.SECONDS));

            stubborn.release.countDown();
            assertTrue(executor.finishedTasks.await(5, TimeUnit.SECONDS));
            assertEquals(Status.CANCELLED, handle.status());
            assertEquals(Status.CANCELLED, result.nodeStatus("stubborn"));
            assertThrows(IllegalStateException.class, () -> result.output("stubborn", String.class));
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void cancelAfterCompletionDoesNotChangeSucceededResult() throws Exception {
        Node node = Node.builder().id("ok").operator(new OkOperator()).build();
        Dag dag = Dag.builder().node(node).build();
        ExecutionHandle handle = DagEngine.builder().build().execute(dag);

        ExecutionResult result = handle.await();
        handle.cancel();

        assertEquals(Status.SUCCEEDED, handle.status());
        assertEquals(Status.SUCCEEDED, handle.await().status());
        assertEquals(Status.SUCCEEDED, result.nodeStatus("ok"));
        assertEquals("kept", result.output("ok", String.class));
    }

    @Test
    void whenConcurrentNodesFailFirstFailureIsRecordedAndOtherIsCancelled() throws Exception {
        ExecutorService executor = daemonPool(2);
        try {
            CyclicBarrier barrier = new CyclicBarrier(2);
            BarrierFailingOperator alpha = new BarrierFailingOperator(barrier, "alpha-boom");
            BarrierFailingOperator beta = new BarrierFailingOperator(barrier, "beta-boom");
            Node alphaNode = Node.builder().id("alpha").operator(alpha).build();
            Node betaNode = Node.builder().id("beta").operator(beta).build();
            Dag dag = Dag.builder().nodes(alphaNode, betaNode).build();

            ExecutionResult result = DagEngine.builder().executor(executor).build()
                    .execute(dag).await();

            assertEquals(Status.FAILED, result.status());
            String failedNodeId = result.failedNodeId().orElseThrow();
            if (failedNodeId.equals("alpha")) {
                assertEquals(Status.FAILED, result.nodeStatus("alpha"));
                assertEquals(Status.CANCELLED, result.nodeStatus("beta"));
                assertSame(alpha.failure, result.failure().orElseThrow());
            } else {
                assertEquals("beta", failedNodeId);
                assertEquals(Status.CANCELLED, result.nodeStatus("alpha"));
                assertEquals(Status.FAILED, result.nodeStatus("beta"));
                assertSame(beta.failure, result.failure().orElseThrow());
            }
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void statusModelIncludesPendingRunningSucceededFailedAndCancelled() {
        assertEquals(
                EnumSet.of(
                        Status.PENDING,
                        Status.RUNNING,
                        Status.SUCCEEDED,
                        Status.FAILED,
                        Status.CANCELLED),
                EnumSet.allOf(Status.class));
    }
}
