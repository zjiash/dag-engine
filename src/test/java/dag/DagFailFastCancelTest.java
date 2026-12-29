package dag;

import org.junit.jupiter.api.Test;

import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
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

    static class NeverRunsOperator implements Operator {
        final AtomicInteger calls = new AtomicInteger();

        @OpExecute
        public String execute(String input) {
            calls.incrementAndGet();
            return input;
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
}
