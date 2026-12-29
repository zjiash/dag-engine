package dag;

import org.junit.jupiter.api.Test;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

class DagEngineLifecycleTest {

    static class ThreadCaptureOperator implements Operator {
        @OpExecute
        public Thread execute() {
            return Thread.currentThread();
        }
    }

    static class ConstantOperator implements Operator {
        @OpExecute
        public String execute() {
            return "ok";
        }
    }

    private static Dag singleNodeDag(Operator operator) {
        return Dag.builder()
                .node(Node.builder().id("node").operator(operator).build())
                .build();
    }

    @Test
    void closingEngineShutsDownSelfCreatedExecutor() throws Exception {
        Thread worker;
        try (DagEngine engine = DagEngine.builder().build()) {
            worker = engine.execute(singleNodeDag(new ThreadCaptureOperator()))
                    .await()
                    .output("node", Thread.class);
        }

        worker.join(5000);
        assertFalse(worker.isAlive(), "self-created worker thread must terminate after close");
    }

    @Test
    void closingEngineDoesNotShutDownCallerProvidedExecutor() throws Exception {
        ExecutorService external = Executors.newFixedThreadPool(2, runnable -> {
            Thread thread = new Thread(runnable, "external-executor-thread");
            thread.setDaemon(true);
            return thread;
        });
        try {
            DagEngine engine = DagEngine.builder().executor(external).build();
            ExecutionResult first = engine.execute(singleNodeDag(new ConstantOperator())).await();
            assertEquals(Status.SUCCEEDED, first.status());

            engine.close();

            assertFalse(external.isShutdown(), "caller-provided executor must not be shut down");
            assertEquals("still alive",
                    external.submit(() -> "still alive").get(5, TimeUnit.SECONDS));

            DagEngine second = DagEngine.builder().executor(external).build();
            try {
                ExecutionResult secondResult =
                        second.execute(singleNodeDag(new ConstantOperator())).await();
                assertEquals(Status.SUCCEEDED, secondResult.status());
            } finally {
                second.close();
            }
        } finally {
            external.shutdownNow();
        }
    }
}
