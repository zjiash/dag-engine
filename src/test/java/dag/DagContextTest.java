package dag;

import org.junit.jupiter.api.Test;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DagContextTest {

    static class OrderContext implements Context {
        final String orderId;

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
}
