package dag;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class DagExecutionTest {

    static class ConstantOperator implements Operator {
        @OpExecute
        public String execute() {
            return "hello";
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
}
