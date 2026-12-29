package dag;

import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;

class DagExecutionIdTest {

    static class ConstantOperator implements Operator {
        @OpExecute
        public String execute() {
            return "ok";
        }
    }

    private static Dag singleNodeDag() {
        return Dag.builder()
                .node(Node.builder().id("node").operator(new ConstantOperator()).build())
                .build();
    }

    @Test
    void executionIdIsAvailableOnHandleAndMatchesResult() throws Exception {
        try (DagEngine engine = DagEngine.builder().build()) {
            ExecutionHandle handle = engine.execute(singleNodeDag());
            String handleId = handle.executionId();
            ExecutionResult result = handle.await();

            assertNotNull(handleId);
            assertFalse(handleId.isBlank());
            assertEquals(handleId, result.executionId());
        }
    }

    @Test
    void eachExecutionGetsAUniqueExecutionId() throws Exception {
        try (DagEngine engine = DagEngine.builder().build()) {
            Dag dag = singleNodeDag();
            Set<String> ids = new HashSet<>();

            for (int i = 0; i < 25; i++) {
                ExecutionHandle handle = engine.execute(dag);
                String handleId = handle.executionId();
                ExecutionResult result = handle.await();

                assertNotNull(handleId);
                assertFalse(handleId.isBlank());
                assertEquals(handleId, result.executionId());
                assertEquals(handle.status(), result.status());
                ids.add(handleId);
            }

            assertEquals(25, ids.size());
        }
    }
}
