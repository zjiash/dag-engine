package dag;

import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DagEngineExecutorTest {

    static class ConstantOperator implements Operator {
        @OpExecute
        public String execute() {
            return "ok";
        }
    }

    @Test
    void customExecutorIsUsedToRunNodes() throws Exception {
        ExecutorService custom = Executors.newFixedThreadPool(2,
                runnable -> new Thread(runnable, "custom-executor-thread"));
        try {
            Operator operator = new Operator() {
                @OpExecute
                public String execute() {
                    return Thread.currentThread().getName();
                }
            };
            Node node = Node.builder().id("thread").operator(operator).build();
            Dag dag = Dag.builder().node(node).build();

            DagEngine engine = DagEngine.builder().executor(custom).build();
            ExecutionResult result = engine.execute(dag).await();

            assertEquals(Status.SUCCEEDED, result.status());
            assertTrue(result.output("thread", String.class).startsWith("custom-executor-thread"),
                    result.output("thread", String.class));
        } finally {
            custom.shutdownNow();
        }
    }

    @Test
    void defaultExecutorUsesBoundedPoolSizedToAvailableProcessors() throws Exception {
        int cpus = Math.max(1, Runtime.getRuntime().availableProcessors());
        AtomicInteger active = new AtomicInteger();
        AtomicInteger maxActive = new AtomicInteger();
        CountDownLatch cpusStarted = new CountDownLatch(cpus);
        CountDownLatch release = new CountDownLatch(1);

        Operator blocking = new Operator() {
            @OpExecute
            public String execute() throws InterruptedException {
                int now = active.incrementAndGet();
                maxActive.accumulateAndGet(now, Math::max);
                cpusStarted.countDown();
                try {
                    release.await();
                } finally {
                    active.decrementAndGet();
                }
                return Thread.currentThread().getName();
            }
        };

        Dag.Builder builder = Dag.builder();
        for (int i = 0; i <= cpus; i++) {
            builder.node(Node.builder().id("n" + i).operator(blocking).build());
        }
        Dag dag = builder.build();

        try (DagEngine engine = DagEngine.builder().build()) {
            ExecutionHandle handle = engine.execute(dag);
            assertTrue(cpusStarted.await(10, TimeUnit.SECONDS));
            release.countDown();

            ExecutionResult result = handle.future().get(10, TimeUnit.SECONDS);
            assertEquals(Status.SUCCEEDED, result.status());
            assertEquals(cpus, maxActive.get(),
                    "default pool must not run more than CPU-core nodes at once");

            Set<String> workerThreads = new HashSet<>();
            for (int i = 0; i <= cpus; i++) {
                workerThreads.add(result.output("n" + i, String.class));
            }
            assertEquals(cpus, workerThreads.size(),
                    "default pool must not create more than CPU-core worker threads");
        } finally {
            release.countDown();
        }
    }

    @Test
    void defaultExecutorRunsFanOutDagWithinQueueCapacity() throws Exception {
        int nodes = 1000;
        Dag.Builder builder = Dag.builder();
        for (int i = 0; i < nodes; i++) {
            builder.node(Node.builder().id("n" + i).operator(new ConstantOperator()).build());
        }
        Dag dag = builder.build();

        try (DagEngine engine = DagEngine.builder().build()) {
            ExecutionResult result = engine.execute(dag).future().get(10, TimeUnit.SECONDS);

            assertEquals(Status.SUCCEEDED, result.status());
            assertEquals(nodes, result.nodeStatuses().size());
            assertTrue(result.nodeStatuses().values().stream()
                    .allMatch(status -> status == Status.SUCCEEDED));
        }
    }

    @Test
    void defaultExecutorFailsFastWhenDagExceedsBoundedQueue() throws Exception {
        // Deliberately larger than the default worker count + bounded queue capacity (1024).
        int nodes = 2048;
        Dag.Builder builder = Dag.builder();
        for (int i = 0; i < nodes; i++) {
            builder.node(Node.builder().id("n" + i).operator(new ConstantOperator()).build());
        }
        Dag dag = builder.build();

        try (DagEngine engine = DagEngine.builder().build()) {
            ExecutionResult result = engine.execute(dag).future().get(10, TimeUnit.SECONDS);

            assertEquals(Status.FAILED, result.status());
            String failedNodeId = result.failedNodeId().orElseThrow();
            assertEquals(Status.FAILED, result.nodeStatus(failedNodeId));
            assertInstanceOf(RejectedExecutionException.class, result.failure().orElseThrow());
            assertTrue(result.nodeStatuses().values().stream()
                    .anyMatch(status -> status == Status.CANCELLED));
        }
    }

    @Test
    void rejectedSubmissionFailsNodeAndTriggersFailFast() throws Exception {
        ThreadPoolExecutor bounded = new ThreadPoolExecutor(1, 1, 0L, TimeUnit.MILLISECONDS,
                new LinkedBlockingQueue<>(1), runnable -> {
                    Thread thread = new Thread(runnable);
                    thread.setDaemon(true);
                    return thread;
                }, new ThreadPoolExecutor.AbortPolicy());
        try {
            Operator operator = new ConstantOperator();
            Dag dag = Dag.builder()
                    .nodes(
                            Node.builder().id("n0").operator(operator).build(),
                            Node.builder().id("n1").operator(operator).build(),
                            Node.builder().id("n2").operator(operator).build())
                    .build();

            try (DagEngine engine = DagEngine.builder().executor(bounded).build()) {
                ExecutionResult result = engine.execute(dag).future().get(5, TimeUnit.SECONDS);

                assertEquals(Status.FAILED, result.status());
                assertEquals("n2", result.failedNodeId().orElseThrow());
                assertEquals(Status.FAILED, result.nodeStatus("n2"));
                assertEquals(Status.CANCELLED, result.nodeStatus("n0"));
                assertEquals(Status.CANCELLED, result.nodeStatus("n1"));
                assertInstanceOf(RejectedExecutionException.class, result.failure().orElseThrow());
            }
        } finally {
            bounded.shutdownNow();
        }
    }
}
