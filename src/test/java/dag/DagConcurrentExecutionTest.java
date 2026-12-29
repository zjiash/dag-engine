package dag;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DagConcurrentExecutionTest {

    static class BarrieredSourceOperator implements Operator {
        private final CyclicBarrier barrier;
        private final AtomicInteger sequence;

        BarrieredSourceOperator(CyclicBarrier barrier, AtomicInteger sequence) {
            this.barrier = barrier;
            this.sequence = sequence;
        }

        @OpExecute
        public Integer execute() throws Exception {
            barrier.await(5, TimeUnit.SECONDS);
            return sequence.incrementAndGet();
        }
    }

    static class DoubleOperator implements Operator {
        @OpExecute
        public Integer execute(Integer value) {
            return value * 2;
        }
    }

    static class FirstRunBlocksOperator implements Operator {
        private final AtomicInteger calls = new AtomicInteger();
        final CountDownLatch firstStarted = new CountDownLatch(1);
        final CountDownLatch releaseFirst = new CountDownLatch(1);

        @OpExecute
        public String execute() throws InterruptedException {
            int call = calls.incrementAndGet();
            if (call == 1) {
                firstStarted.countDown();
                releaseFirst.await();
            }
            return "call-" + call;
        }
    }

    private static ExecutorService daemonPool(int threads) {
        return Executors.newFixedThreadPool(threads, runnable -> {
            Thread thread = new Thread(runnable);
            thread.setDaemon(true);
            return thread;
        });
    }

    @Test
    void sameDagExecutedConcurrentlyYieldsIsolatedResultsAndNodeStates() throws Exception {
        int executions = 4;
        ExecutorService executor = daemonPool(executions);
        try (DagEngine engine = DagEngine.builder().executor(executor).build()) {
            CyclicBarrier barrier = new CyclicBarrier(executions);
            AtomicInteger sequence = new AtomicInteger();
            Node source = Node.builder().id("source")
                    .operator(new BarrieredSourceOperator(barrier, sequence)).build();
            Node doubled = Node.builder().id("doubled")
                    .operator(new DoubleOperator()).build();
            Dag dag = Dag.builder()
                    .nodes(source, doubled)
                    .edge(Edge.from(source).to(doubled))
                    .build();

            List<ExecutionHandle> handles = new ArrayList<>();
            for (int i = 0; i < executions; i++) {
                handles.add(engine.execute(dag));
            }

            Set<String> executionIds = new HashSet<>();
            Set<Integer> sourceOutputs = new HashSet<>();
            for (ExecutionHandle handle : handles) {
                ExecutionResult result = handle.await();

                assertEquals(Status.SUCCEEDED, result.status());
                assertEquals(Status.SUCCEEDED, result.nodeStatus("source"));
                assertEquals(Status.SUCCEEDED, result.nodeStatus("doubled"));

                int sourceOutput = result.output("source", Integer.class);
                int doubledOutput = result.output("doubled", Integer.class);
                assertEquals(sourceOutput * 2, doubledOutput,
                        "each execution must only see its own node outputs");

                sourceOutputs.add(sourceOutput);
                executionIds.add(handle.executionId());
                assertEquals(handle.executionId(), result.executionId());
            }

            assertEquals(executions, sourceOutputs.size());
            assertEquals(executions, executionIds.size());
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void oneExecutionRunningDoesNotBlockAnotherExecutionOfSameDag() throws Exception {
        ExecutorService executor = daemonPool(2);
        try (DagEngine engine = DagEngine.builder().executor(executor).build()) {
            FirstRunBlocksOperator operator = new FirstRunBlocksOperator();
            Dag dag = Dag.builder()
                    .node(Node.builder().id("node").operator(operator).build())
                    .build();

            ExecutionHandle first = engine.execute(dag);
            try {
                assertTrue(operator.firstStarted.await(5, TimeUnit.SECONDS));

                ExecutionResult secondResult = engine.execute(dag).await();
                assertEquals(Status.SUCCEEDED, secondResult.status());
                assertEquals(Status.SUCCEEDED, secondResult.nodeStatus("node"));
                assertEquals("call-2", secondResult.output("node", String.class));
                assertEquals(Status.RUNNING, first.status());
                assertFalse(first.future().isDone());
                assertNotNull(first.executionId());
                assertNotEquals(first.executionId(), secondResult.executionId());
            } finally {
                operator.releaseFirst.countDown();
            }

            ExecutionResult firstResult = first.await();
            assertEquals(Status.SUCCEEDED, firstResult.status());
            assertEquals(Status.SUCCEEDED, firstResult.nodeStatus("node"));
            assertEquals("call-1", firstResult.output("node", String.class));
            assertEquals(first.executionId(), firstResult.executionId());
        } finally {
            executor.shutdownNow();
        }
    }
}
