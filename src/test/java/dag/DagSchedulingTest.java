package dag;

import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DagSchedulingTest {

    static class BarrierBranchOperator implements Operator {
        private final CyclicBarrier barrier;
        private final String result;

        BarrierBranchOperator(CyclicBarrier barrier, String result) {
            this.barrier = barrier;
            this.result = result;
        }

        @OpExecute
        public String execute() throws Exception {
            barrier.await(5, TimeUnit.SECONDS);
            return result;
        }
    }

    static class SourceOperator implements Operator {
        @OpExecute
        public String execute() {
            return "v";
        }
    }

    static class FanOutBranchOperator implements Operator {
        private final CyclicBarrier barrier;
        private final String prefix;

        FanOutBranchOperator(CyclicBarrier barrier, String prefix) {
            this.barrier = barrier;
            this.prefix = prefix;
        }

        @OpExecute
        public String execute(String input) throws Exception {
            barrier.await(5, TimeUnit.SECONDS);
            return prefix + input;
        }
    }

    static class JoinOperator implements Operator {
        @OpExecute
        public String execute(String left, String right) {
            return left + "|" + right;
        }
    }

    static class BlockingRootOperator implements Operator {
        final CountDownLatch started = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);

        @OpExecute
        public String execute() throws InterruptedException {
            started.countDown();
            release.await();
            return "slow";
        }
    }

    static class ConstantOperator implements Operator {
        private final String value;

        ConstantOperator(String value) {
            this.value = value;
        }

        @OpExecute
        public String execute() {
            return value;
        }
    }

    static class ChildOperator implements Operator {
        private final CountDownLatch started;

        ChildOperator(CountDownLatch started) {
            this.started = started;
        }

        @OpExecute
        public String execute(String input) {
            started.countDown();
            return input + "!";
        }
    }

    static class FirstPredecessorOperator implements Operator {
        final AtomicBoolean done = new AtomicBoolean();
        final CountDownLatch finished = new CountDownLatch(1);

        @OpExecute
        public String execute() {
            done.set(true);
            finished.countDown();
            return "a";
        }
    }

    static class SecondPredecessorOperator implements Operator {
        final AtomicBoolean done = new AtomicBoolean();
        final CountDownLatch started = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);

        @OpExecute
        public String execute() throws InterruptedException {
            started.countDown();
            release.await();
            done.set(true);
            return "b";
        }
    }

    static class JoinCheckingOperator implements Operator {
        private final AtomicBoolean firstDone;
        private final AtomicBoolean secondDone;
        final CountDownLatch started = new CountDownLatch(1);

        JoinCheckingOperator(AtomicBoolean firstDone, AtomicBoolean secondDone) {
            this.firstDone = firstDone;
            this.secondDone = secondDone;
        }

        @OpExecute
        public String execute(String a, String b) {
            started.countDown();
            return firstDone.get() + ":" + secondDone.get() + ":" + a + b;
        }
    }

    static class ConcurrencyTrackingOperator implements Operator {
        private final AtomicInteger active;
        private final AtomicInteger maxActive;
        private final CountDownLatch release;
        private final CountDownLatch twoActive;
        private final CountDownLatch threeActive;

        ConcurrencyTrackingOperator(AtomicInteger active, AtomicInteger maxActive,
                                    CountDownLatch release, CountDownLatch twoActive,
                                    CountDownLatch threeActive) {
            this.active = active;
            this.maxActive = maxActive;
            this.release = release;
            this.twoActive = twoActive;
            this.threeActive = threeActive;
        }

        @OpExecute
        public Integer execute() throws InterruptedException {
            int now = active.incrementAndGet();
            maxActive.accumulateAndGet(now, Math::max);
            if (now >= 2) {
                twoActive.countDown();
            }
            if (now >= 3) {
                threeActive.countDown();
            }
            try {
                release.await();
                return now;
            } finally {
                active.decrementAndGet();
            }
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
    void independentBranchesExecuteConcurrently() throws Exception {
        ExecutorService executor = daemonPool(2);
        try {
            CyclicBarrier barrier = new CyclicBarrier(2);
            Node a = Node.builder().id("a").operator(new BarrierBranchOperator(barrier, "a")).build();
            Node b = Node.builder().id("b").operator(new BarrierBranchOperator(barrier, "b")).build();
            Dag dag = Dag.builder().nodes(a, b).build();

            ExecutionResult result = DagEngine.builder().executor(executor).build()
                    .execute(dag).await();

            assertEquals(Status.SUCCEEDED, result.status());
            assertEquals("a", result.output("a", String.class));
            assertEquals("b", result.output("b", String.class));
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void diamondDagFansOutAndFansInPredecessorOutputsInEdgeListOrder() throws Exception {
        ExecutorService executor = daemonPool(3);
        try {
            CyclicBarrier barrier = new CyclicBarrier(2);
            Node source = Node.builder().id("source").operator(new SourceOperator()).build();
            Node left = Node.builder().id("left")
                    .operator(new FanOutBranchOperator(barrier, "L:")).build();
            Node right = Node.builder().id("right")
                    .operator(new FanOutBranchOperator(barrier, "R:")).build();
            Node join = Node.builder().id("join").operator(new JoinOperator()).build();
            Dag dag = Dag.builder()
                    .nodes(source, left, right, join)
                    .edges(
                            Edge.from(source).to(left),
                            Edge.from(source).to(right),
                            Edge.from(left).to(join),
                            Edge.from(right).to(join))
                    .build();

            ExecutionResult result = DagEngine.builder().executor(executor).build()
                    .execute(dag).await();

            assertEquals(Status.SUCCEEDED, result.status());
            assertEquals("L:v", result.output("left", String.class));
            assertEquals("R:v", result.output("right", String.class));
            assertEquals("L:v|R:v", result.output("join", String.class));
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void successorIsScheduledAsSoonAsItsPredecessorCompletes() throws Exception {
        ExecutorService executor = daemonPool(2);
        try {
            BlockingRootOperator slow = new BlockingRootOperator();
            CountDownLatch childStarted = new CountDownLatch(1);
            Node slowNode = Node.builder().id("slow").operator(slow).build();
            Node fastNode = Node.builder().id("fast")
                    .operator(new ConstantOperator("fast")).build();
            Node childNode = Node.builder().id("child")
                    .operator(new ChildOperator(childStarted)).build();
            Dag dag = Dag.builder()
                    .nodes(slowNode, fastNode, childNode)
                    .edge(Edge.from(fastNode).to(childNode))
                    .build();

            ExecutionHandle handle = DagEngine.builder().executor(executor).build()
                    .execute(dag);
            try {
                assertTrue(slow.started.await(5, TimeUnit.SECONDS));
                assertTrue(childStarted.await(5, TimeUnit.SECONDS),
                        "child must run after its own predecessor without waiting for other branches");
                assertEquals(Status.RUNNING, handle.status());
                assertFalse(handle.future().isDone());
            } finally {
                slow.release.countDown();
            }

            ExecutionResult result = handle.await();
            assertEquals(Status.SUCCEEDED, result.status());
            assertEquals("slow", result.output("slow", String.class));
            assertEquals("fast", result.output("fast", String.class));
            assertEquals("fast!", result.output("child", String.class));
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void nodeIsScheduledOnlyAfterAllPredecessorsSucceed() throws Exception {
        ExecutorService executor = daemonPool(2);
        try {
            FirstPredecessorOperator first = new FirstPredecessorOperator();
            SecondPredecessorOperator second = new SecondPredecessorOperator();
            JoinCheckingOperator join = new JoinCheckingOperator(first.done, second.done);
            Node firstNode = Node.builder().id("first").operator(first).build();
            Node secondNode = Node.builder().id("second").operator(second).build();
            Node joinNode = Node.builder().id("join").operator(join).build();
            Dag dag = Dag.builder()
                    .nodes(firstNode, secondNode, joinNode)
                    .edges(Edge.from(firstNode).to(joinNode), Edge.from(secondNode).to(joinNode))
                    .build();

            ExecutionHandle handle = DagEngine.builder().executor(executor).build()
                    .execute(dag);
            try {
                assertTrue(first.finished.await(5, TimeUnit.SECONDS));
                assertFalse(join.started.await(200, TimeUnit.MILLISECONDS),
                        "join must wait for every predecessor to succeed");
            } finally {
                second.release.countDown();
            }

            ExecutionResult result = handle.await();
            assertEquals(Status.SUCCEEDED, result.status());
            assertEquals("true:true:ab", result.output("join", String.class));
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void unsetMaxParallelismLeavesConcurrencyLimitedOnlyByExecutor() throws Exception {
        ExecutorService executor = daemonPool(4);
        try {
            CyclicBarrier barrier = new CyclicBarrier(4);
            Dag.Builder builder = Dag.builder();
            for (int i = 0; i < 4; i++) {
                builder.node(Node.builder().id("n" + i)
                        .operator(new BarrierBranchOperator(barrier, "n" + i)).build());
            }
            Dag dag = builder.build();

            ExecutionResult result = DagEngine.builder().executor(executor).build()
                    .execute(dag).await();

            assertEquals(Status.SUCCEEDED, result.status());
            for (int i = 0; i < 4; i++) {
                assertEquals("n" + i, result.output("n" + i, String.class));
            }
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void maxParallelismLimitsConcurrentlyRunningNodes() throws Exception {
        ExecutorService executor = daemonPool(4);
        try {
            AtomicInteger active = new AtomicInteger();
            AtomicInteger maxActive = new AtomicInteger();
            CountDownLatch twoActive = new CountDownLatch(1);
            CountDownLatch threeActive = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            Operator operator = new ConcurrencyTrackingOperator(
                    active, maxActive, release, twoActive, threeActive);
            Dag.Builder builder = Dag.builder().maxParallelism(2);
            for (int i = 0; i < 4; i++) {
                builder.node(Node.builder().id("n" + i).operator(operator).build());
            }
            Dag dag = builder.build();

            ExecutionHandle handle = DagEngine.builder().executor(executor).build()
                    .execute(dag);
            try {
                assertTrue(twoActive.await(5, TimeUnit.SECONDS));
                assertFalse(threeActive.await(200, TimeUnit.MILLISECONDS),
                        "more than maxParallelism nodes must never run at once");
                assertEquals(2, maxActive.get());
            } finally {
                release.countDown();
            }

            ExecutionResult result = handle.await();
            assertEquals(Status.SUCCEEDED, result.status());
            assertEquals(2, maxActive.get());
        } finally {
            executor.shutdownNow();
        }
    }
}
