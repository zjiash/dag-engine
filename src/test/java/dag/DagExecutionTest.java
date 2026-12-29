package dag;

import org.junit.jupiter.api.Test;

import java.util.EnumSet;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DagExecutionTest {

    static class ConstantOperator implements Operator {
        @OpExecute
        public String execute() {
            return "hello";
        }
    }

    static class TenOperator implements Operator {
        @OpExecute
        public Integer execute() {
            return 10;
        }
    }

    static class AddTenOperator implements Operator {
        @OpExecute
        public Integer execute(Integer value) {
            return value + 10;
        }
    }

    static class DescribeOperator implements Operator {
        @OpExecute
        public String execute(Integer value) {
            return "value=" + value;
        }
    }

    static class LabelOperator implements Operator {
        @OpExecute
        public String execute() {
            return "item";
        }
    }

    static class CountOperator implements Operator {
        @OpExecute
        public Integer execute() {
            return 3;
        }
    }

    static class CombineOperator implements Operator {
        @OpExecute
        public String execute(String label, Integer count) {
            return label + "#" + count;
        }
    }

    static class CombineReversedOperator implements Operator {
        @OpExecute
        public String execute(Integer count, String label) {
            return count + "@" + label;
        }
    }

    static class BlockingOperator implements Operator {
        final CountDownLatch started = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);

        @OpExecute
        public String execute() throws InterruptedException {
            started.countDown();
            release.await();
            return "done";
        }
    }

    @Test
    void singleNodeWorkflowSucceedsAndExposesOutput() throws Exception {
        Node node = Node.builder().id("greet").operator(new ConstantOperator()).build();
        Dag dag = Dag.builder().node(node).build();
        DagEngine engine = DagEngine.builder().build();

        ExecutionHandle handle = engine.execute(dag);
        ExecutionResult result = handle.await();

        assertEquals(Status.SUCCEEDED, result.status());
        assertEquals(Status.SUCCEEDED, result.nodeStatus("greet"));
        assertEquals("hello", result.output("greet", String.class));
    }

    @Test
    void linearChainExecutesInDependencyOrderAndPassesOutputs() throws Exception {
        Node describe = Node.builder().id("describe").operator(new DescribeOperator()).build();
        Node addTen = Node.builder().id("addTen").operator(new AddTenOperator()).build();
        Node ten = Node.builder().id("ten").operator(new TenOperator()).build();
        Dag dag = Dag.builder()
                .nodes(describe, addTen, ten)
                .edges(Edge.from(ten).to(addTen), Edge.from(addTen).to(describe))
                .build();

        ExecutionResult result = DagEngine.builder().build().execute(dag).await();

        assertEquals(Status.SUCCEEDED, result.status());
        assertEquals(Status.SUCCEEDED, result.nodeStatus("ten"));
        assertEquals(Status.SUCCEEDED, result.nodeStatus("addTen"));
        assertEquals(Status.SUCCEEDED, result.nodeStatus("describe"));
        assertEquals(10, result.output("ten", Integer.class));
        assertEquals(20, result.output("addTen", Integer.class));
        assertEquals("value=20", result.output("describe", String.class));
    }

    @Test
    void predecessorOutputsBindToSuccessorParametersInEdgeListOrder() throws Exception {
        Node label = Node.builder().id("label").operator(new LabelOperator()).build();
        Node count = Node.builder().id("count").operator(new CountOperator()).build();
        Node combine = Node.builder().id("combine").operator(new CombineOperator()).build();
        Dag dag = Dag.builder()
                .nodes(combine, label, count)
                .edges(Edge.from(label).to(combine), Edge.from(count).to(combine))
                .build();

        ExecutionResult result = DagEngine.builder().build().execute(dag).await();

        assertEquals("item#3", result.output("combine", String.class));
    }

    @Test
    void edgeListOrderDecidesWhichOutputBindsToWhichParameter() throws Exception {
        Node count = Node.builder().id("count").operator(new CountOperator()).build();
        Node label = Node.builder().id("label").operator(new LabelOperator()).build();
        Node combine = Node.builder().id("combine").operator(new CombineReversedOperator()).build();
        Dag dag = Dag.builder()
                .nodes(label, count, combine)
                .edges(Edge.from(count).to(combine), Edge.from(label).to(combine))
                .build();

        ExecutionResult result = DagEngine.builder().build().execute(dag).await();

        assertEquals("3@item", result.output("combine", String.class));
    }

    @Test
    void outputReadRejectsWrongType() throws Exception {
        Node node = Node.builder().id("greet").operator(new ConstantOperator()).build();
        Dag dag = Dag.builder().node(node).build();
        ExecutionResult result = DagEngine.builder().build().execute(dag).await();

        assertThrows(ClassCastException.class, () -> result.output("greet", Integer.class));
    }

    @Test
    void executeIsAsynchronousAndReportsRunningStatusUntilCompletion() throws Exception {
        BlockingOperator operator = new BlockingOperator();
        Node node = Node.builder().id("slow").operator(operator).build();
        Dag dag = Dag.builder().node(node).build();
        DagEngine engine = DagEngine.builder().build();

        ExecutionHandle handle = engine.execute(dag);

        assertTrue(operator.started.await(5, TimeUnit.SECONDS));
        assertEquals(Status.RUNNING, handle.status());
        assertFalse(handle.future().isDone());

        operator.release.countDown();

        ExecutionResult result = handle.await();
        assertEquals(Status.SUCCEEDED, result.status());
        assertEquals(Status.SUCCEEDED, result.nodeStatus("slow"));
        assertEquals(Status.SUCCEEDED, handle.status());
        assertEquals(result, handle.future().get());
    }

    @Test
    void statusModelIncludesPendingRunningAndSucceeded() {
        assertTrue(EnumSet.allOf(Status.class)
                .containsAll(EnumSet.of(Status.PENDING, Status.RUNNING, Status.SUCCEEDED)));
    }
}
