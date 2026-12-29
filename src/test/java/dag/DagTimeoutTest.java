package dag;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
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
}
