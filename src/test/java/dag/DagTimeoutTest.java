package dag;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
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
}
