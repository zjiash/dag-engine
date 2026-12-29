package dag;

import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DagContextTest {

    static class OrderContext implements Context {
        final String orderId;
        final AtomicReference<String> note = new AtomicReference<>();

        OrderContext(String orderId) {
            this.orderId = orderId;
        }
    }

    static class OtherContext implements Context {
    }

    static class NullContextProbeOperator implements Operator {
        final AtomicBoolean executed = new AtomicBoolean();
        final AtomicReference<Context> seen = new AtomicReference<>();
        final AtomicReference<IllegalStateException> typedFailure = new AtomicReference<>();

        @OpExecute
        public String execute() {
            executed.set(true);
            seen.set(Contexts.current());
            try {
                Contexts.current(OrderContext.class);
            } catch (IllegalStateException e) {
                typedFailure.set(e);
            }
            return "ok";
        }
    }

    static class ContextAwareOperator implements Operator {
        final AtomicReference<Context> currentSeen = new AtomicReference<>();
        final AtomicReference<OrderContext> typedSeen = new AtomicReference<>();
        final AtomicReference<Context> helperSeen = new AtomicReference<>();
        final AtomicReference<String> threadName = new AtomicReference<>();

        @OpExecute
        public String execute() {
            threadName.set(Thread.currentThread().getName());
            currentSeen.set(Contexts.current());
            typedSeen.set(readTypedFromHelper());
            return typedSeen.get().orderId;
        }

        private OrderContext readTypedFromHelper() {
            helperSeen.set(Contexts.current());
            return Contexts.current(OrderContext.class);
        }
    }

    static class RootContextOperator implements Operator {
        final AtomicReference<Context> seen = new AtomicReference<>();
        final AtomicReference<OrderContext> typed = new AtomicReference<>();

        @OpExecute
        public String execute() {
            seen.set(Contexts.current());
            OrderContext context = Contexts.current(OrderContext.class);
            typed.set(context);
            context.note.set("root-note");
            return "root";
        }
    }

    static class ChildContextOperator implements Operator {
        final AtomicReference<Context> seen = new AtomicReference<>();
        final AtomicReference<OrderContext> typed = new AtomicReference<>();

        @OpExecute
        public String execute(String input) {
            seen.set(Contexts.current());
            OrderContext context = Contexts.current(OrderContext.class);
            typed.set(context);
            return input + ":" + context.note.get();
        }
    }

    static class PrimaryFailsFallbackContextOperator implements Operator {
        final AtomicReference<Context> primarySeen = new AtomicReference<>();
        final AtomicReference<Context> fallbackSeen = new AtomicReference<>();
        final AtomicReference<OrderContext> fallbackTyped = new AtomicReference<>();

        @OpExecute
        public String execute(String input) {
            primarySeen.set(Contexts.current());
            throw new IllegalStateException("primary-fails");
        }

        @OpFallback
        public String fallback(String input) {
            OrderContext context = readContextFromHelper();
            return input + ":" + context.note.get();
        }

        private OrderContext readContextFromHelper() {
            fallbackSeen.set(Contexts.current());
            OrderContext context = Contexts.current(OrderContext.class);
            fallbackTyped.set(context);
            return context;
        }
    }

    static class BarrierContextOperator implements Operator {
        final CyclicBarrier barrier;
        final AtomicReference<Context> seen = new AtomicReference<>();
        final AtomicReference<OrderContext> typed = new AtomicReference<>();
        final AtomicReference<String> threadName = new AtomicReference<>();

        BarrierContextOperator(CyclicBarrier barrier) {
            this.barrier = barrier;
        }

        @OpExecute
        public String execute() throws Exception {
            barrier.await(5, TimeUnit.SECONDS);
            threadName.set(Thread.currentThread().getName());
            seen.set(Contexts.current());
            typed.set(Contexts.current(OrderContext.class));
            return typed.get().orderId;
        }
    }

    static class BlockingContextOperator implements Operator {
        final CountDownLatch entered;
        final CountDownLatch release;
        final AtomicReference<Context> seen = new AtomicReference<>();
        final AtomicReference<OrderContext> typed = new AtomicReference<>();
        final AtomicReference<String> threadName = new AtomicReference<>();

        BlockingContextOperator(CountDownLatch entered, CountDownLatch release) {
            this.entered = entered;
            this.release = release;
        }

        @OpExecute
        public String execute() throws InterruptedException {
            threadName.set(Thread.currentThread().getName());
            seen.set(Contexts.current());
            typed.set(Contexts.current(OrderContext.class));
            entered.countDown();
            release.await();
            return typed.get().orderId;
        }
    }

    static class WrongContextTypeOperator implements Operator {
        final AtomicBoolean otherContextTypeRejected = new AtomicBoolean();

        @OpExecute
        public String execute() {
            try {
                Contexts.current(OtherContext.class);
            } catch (IllegalStateException e) {
                otherContextTypeRejected.set(true);
            }
            return Contexts.current(String.class).toString();
        }
    }

    private static ExecutorService namedPool(String prefix, int size) {
        AtomicInteger count = new AtomicInteger();
        return Executors.newFixedThreadPool(size, runnable -> {
            Thread thread = new Thread(runnable, prefix + "-" + count.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        });
    }

    @Test
    void currentIsNullOutsideExecutionAndTypedAccessThrowsIllegalStateException() {
        assertNull(Contexts.current());
        assertThrows(IllegalStateException.class, () -> Contexts.current(OrderContext.class));
    }

    @Test
    void executeAcceptsNullContextAndOperatorSeesNoContext() throws Exception {
        NullContextProbeOperator operator = new NullContextProbeOperator();
        Dag dag = Dag.builder().node(Node.builder().id("node").operator(operator).build()).build();
        DagEngine engine = DagEngine.builder().build();
        try {
            ExecutionResult result = engine.execute(dag, null).await();

            assertEquals(Status.SUCCEEDED, result.status());
            assertTrue(operator.executed.get());
            assertNull(operator.seen.get());
            assertInstanceOf(IllegalStateException.class, operator.typedFailure.get());
        } finally {
            engine.close();
        }
    }

    @Test
    void executeWithoutContextIsEquivalentToNullContext() throws Exception {
        NullContextProbeOperator operator = new NullContextProbeOperator();
        Dag dag = Dag.builder().node(Node.builder().id("node").operator(operator).build()).build();
        DagEngine engine = DagEngine.builder().build();
        try {
            ExecutionResult result = engine.execute(dag).await();

            assertEquals(Status.SUCCEEDED, result.status());
            assertTrue(operator.executed.get());
            assertNull(operator.seen.get());
            assertInstanceOf(IllegalStateException.class, operator.typedFailure.get());
        } finally {
            engine.close();
        }
    }

    @Test
    void contextIsVisibleInOpExecuteOnRealThreadPoolIncludingSynchronousCalls() throws Exception {
        ExecutorService pool = namedPool("context-pool", 1);
        DagEngine engine = DagEngine.builder().executor(pool).build();
        try {
            OrderContext context = new OrderContext("order-1");
            ContextAwareOperator operator = new ContextAwareOperator();
            Dag dag = Dag.builder()
                    .node(Node.builder().id("node").operator(operator).build())
                    .build();

            ExecutionResult result = engine.execute(dag, context).await();

            assertEquals(Status.SUCCEEDED, result.status());
            assertEquals("order-1", result.output("node", String.class));
            assertTrue(operator.threadName.get().startsWith("context-pool-"),
                    "operator must run on the engine's worker pool, was " + operator.threadName.get());
            assertSame(context, operator.currentSeen.get());
            assertSame(context, operator.typedSeen.get());
            assertSame(context, operator.helperSeen.get());
        } finally {
            engine.close();
            pool.shutdownNow();
        }
    }

    @Test
    void allNodesIncludingFallbackShareTheSameContextInstanceInOneExecution() throws Exception {
        ExecutorService pool = namedPool("context-pool", 4);
        DagEngine engine = DagEngine.builder().executor(pool).build();
        try {
            OrderContext context = new OrderContext("order-1");
            RootContextOperator root = new RootContextOperator();
            ChildContextOperator left = new ChildContextOperator();
            ChildContextOperator right = new ChildContextOperator();
            PrimaryFailsFallbackContextOperator failing = new PrimaryFailsFallbackContextOperator();
            Node rootNode = Node.builder().id("root").operator(root).build();
            Node leftNode = Node.builder().id("left").operator(left).build();
            Node rightNode = Node.builder().id("right").operator(right).build();
            Node failNode = Node.builder().id("fail").operator(failing).build();
            Dag dag = Dag.builder()
                    .nodes(rootNode, leftNode, rightNode, failNode)
                    .edges(
                            Edge.from(rootNode).to(leftNode),
                            Edge.from(rootNode).to(rightNode),
                            Edge.from(rootNode).to(failNode))
                    .build();

            ExecutionResult result = engine.execute(dag, context).await();

            assertEquals(Status.SUCCEEDED, result.status());
            assertEquals("root:root-note", result.output("left", String.class));
            assertEquals("root:root-note", result.output("right", String.class));
            assertEquals("root:root-note", result.output("fail", String.class));
            assertTrue(result.usedFallback("fail"));
            assertSame(context, root.seen.get());
            assertSame(context, root.typed.get());
            assertSame(context, left.seen.get());
            assertSame(context, left.typed.get());
            assertSame(context, right.seen.get());
            assertSame(context, right.typed.get());
            assertSame(context, failing.primarySeen.get());
            assertSame(context, failing.fallbackSeen.get());
            assertSame(context, failing.fallbackTyped.get());
        } finally {
            engine.close();
            pool.shutdownNow();
        }
    }

    @Test
    void contextsAreIsolatedBetweenConcurrentExecutionsOnSharedPool() throws Exception {
        ExecutorService pool = namedPool("context-pool", 2);
        DagEngine engine = DagEngine.builder().executor(pool).build();
        try {
            CyclicBarrier bothExecutionsRunning = new CyclicBarrier(2);
            BarrierContextOperator opA = new BarrierContextOperator(bothExecutionsRunning);
            BarrierContextOperator opB = new BarrierContextOperator(bothExecutionsRunning);
            Dag dagA = Dag.builder().node(Node.builder().id("a").operator(opA).build()).build();
            Dag dagB = Dag.builder().node(Node.builder().id("b").operator(opB).build()).build();
            OrderContext contextA = new OrderContext("A");
            OrderContext contextB = new OrderContext("B");

            ExecutionHandle handleA = engine.execute(dagA, contextA);
            ExecutionHandle handleB = engine.execute(dagB, contextB);
            ExecutionResult resultA = handleA.await();
            ExecutionResult resultB = handleB.await();

            assertEquals(Status.SUCCEEDED, resultA.status());
            assertEquals(Status.SUCCEEDED, resultB.status());
            assertEquals("A", resultA.output("a", String.class));
            assertEquals("B", resultB.output("b", String.class));
            assertNotEquals(opA.threadName.get(), opB.threadName.get());
            assertSame(contextA, opA.seen.get());
            assertSame(contextA, opA.typed.get());
            assertSame(contextB, opB.seen.get());
            assertSame(contextB, opB.typed.get());
        } finally {
            engine.close();
            pool.shutdownNow();
        }
    }

    @Test
    void contextIsOnlyVisibleWhileOperatorRunsOnItsWorkerThread() throws Exception {
        ExecutorService pool = namedPool("context-pool", 1);
        DagEngine engine = DagEngine.builder().executor(pool).build();
        try {
            CountDownLatch entered = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            BlockingContextOperator operator = new BlockingContextOperator(entered, release);
            Dag dag = Dag.builder()
                    .node(Node.builder().id("blocking").operator(operator).build())
                    .build();
            OrderContext context = new OrderContext("order-1");

            ExecutionHandle handle = engine.execute(dag, context);
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            assertNull(Contexts.current(), "context must not be visible on the caller thread");
            assertThrows(IllegalStateException.class, () -> Contexts.current(OrderContext.class));
            release.countDown();

            ExecutionResult result = handle.await();
            assertEquals(Status.SUCCEEDED, result.status());
            assertEquals("order-1", result.output("blocking", String.class));
            assertSame(context, operator.seen.get());
            assertSame(context, operator.typed.get());
            assertNull(Contexts.current(), "context must not be visible on the caller thread");

            AtomicReference<String> probeThread = new AtomicReference<>();
            AtomicReference<Context> probeContext = new AtomicReference<>();
            AtomicReference<IllegalStateException> probeTypedFailure = new AtomicReference<>();
            Future<?> probe = pool.submit(() -> {
                probeThread.set(Thread.currentThread().getName());
                probeContext.set(Contexts.current());
                try {
                    Contexts.current(OrderContext.class);
                } catch (IllegalStateException e) {
                    probeTypedFailure.set(e);
                }
            });
            probe.get(5, TimeUnit.SECONDS);

            assertEquals(operator.threadName.get(), probeThread.get(),
                    "probe must run on the same pooled worker thread");
            assertNull(probeContext.get(), "context must not leak onto the pooled worker thread");
            assertInstanceOf(IllegalStateException.class, probeTypedFailure.get());
        } finally {
            engine.close();
            pool.shutdownNow();
        }
    }

    @Test
    void nullContextExecutionDoesNotSeePreviousExecutionsContextOnSameWorkerThread()
            throws Exception {
        ExecutorService pool = namedPool("context-pool", 1);
        DagEngine engine = DagEngine.builder().executor(pool).build();
        try {
            ContextAwareOperator withContext = new ContextAwareOperator();
            Dag contextDag = Dag.builder()
                    .node(Node.builder().id("node").operator(withContext).build())
                    .build();
            ExecutionResult first = engine.execute(contextDag, new OrderContext("first")).await();
            assertEquals(Status.SUCCEEDED, first.status());

            NullContextProbeOperator withoutContext = new NullContextProbeOperator();
            Dag nullContextDag = Dag.builder()
                    .node(Node.builder().id("node").operator(withoutContext).build())
                    .build();
            ExecutionResult second = engine.execute(nullContextDag, null).await();

            assertEquals(Status.SUCCEEDED, second.status());
            assertTrue(withoutContext.executed.get());
            assertNull(withoutContext.seen.get());
            assertInstanceOf(IllegalStateException.class, withoutContext.typedFailure.get());
        } finally {
            engine.close();
            pool.shutdownNow();
        }
    }

    @Test
    void typedAccessThrowsIllegalStateExceptionWhenContextTypeDoesNotMatch() throws Exception {
        DagEngine engine = DagEngine.builder().build();
        try {
            WrongContextTypeOperator operator = new WrongContextTypeOperator();
            Dag dag = Dag.builder()
                    .node(Node.builder().id("node").operator(operator).build())
                    .build();

            ExecutionResult result = engine.execute(dag, new OrderContext("order-1")).await();

            assertEquals(Status.FAILED, result.status());
            assertTrue(operator.otherContextTypeRejected.get());
            assertInstanceOf(IllegalStateException.class, result.failure().orElseThrow());
        } finally {
            engine.close();
        }
    }
}
