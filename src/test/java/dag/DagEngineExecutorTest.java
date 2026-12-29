package dag;

import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DagEngineExecutorTest {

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
        AtomicInteger started = new AtomicInteger();
        CountDownLatch cpusStarted = new CountDownLatch(cpus);
        CountDownLatch extraStarted = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);

        Operator blocking = new Operator() {
            @OpExecute
            public Integer execute() throws InterruptedException {
                int now = active.incrementAndGet();
                maxActive.accumulateAndGet(now, Math::max);
                if (started.incrementAndGet() <= cpus) {
                    cpusStarted.countDown();
                } else {
                    extraStarted.countDown();
                }
                release.await();
                active.decrementAndGet();
                return now;
            }
        };

        Dag.Builder builder = Dag.builder();
        for (int i = 0; i <= cpus; i++) {
            builder.node(Node.builder().id("n" + i).operator(blocking).build());
        }
        Dag dag = builder.build();

        DagEngine engine = DagEngine.builder().build();
        ExecutionHandle handle = engine.execute(dag);

        assertTrue(cpusStarted.await(10, TimeUnit.SECONDS));
        assertFalse(extraStarted.await(200, TimeUnit.MILLISECONDS),
                "default pool must not run more than CPU-core nodes at once");
        release.countDown();

        ExecutionResult result = handle.await();
        assertEquals(Status.SUCCEEDED, result.status());
        assertEquals(cpus, maxActive.get());
    }
}
