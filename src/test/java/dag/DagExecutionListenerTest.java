package dag;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;

class DagExecutionListenerTest {

    static class SeedOperator implements Operator {
        @OpExecute
        public String execute() {
            return "seed";
        }
    }

    static class SuffixOperator implements Operator {
        @OpExecute
        public String execute(String input) {
            return input + "-suffix";
        }
    }

    static class FailingOperator implements Operator {
        final IllegalStateException failure = new IllegalStateException("boom");

        @OpExecute
        public String execute() {
            throw failure;
        }
    }

    private static Node node(String id, Operator operator) {
        return Node.builder().id(id).operator(operator).build();
    }

    @Test
    void successfulExecutionEmitsWorkflowAndNodeEventsInOrder() throws Exception {
        List<String> events = Collections.synchronizedList(new ArrayList<>());
        List<String> eventExecutionIds = Collections.synchronizedList(new ArrayList<>());
        List<Object> succeededOutputs = Collections.synchronizedList(new ArrayList<>());
        AtomicReference<ExecutionResult> finishedResult = new AtomicReference<>();
        ExecutionListener listener = new ExecutionListener() {
            @Override
            public void workflowStarted(String executionId) {
                events.add("workflowStarted");
                eventExecutionIds.add(executionId);
            }

            @Override
            public void nodeStarted(String executionId, String nodeId) {
                events.add("nodeStarted:" + nodeId);
                eventExecutionIds.add(executionId);
            }

            @Override
            public void nodeSucceeded(String executionId, String nodeId, Object output) {
                events.add("nodeSucceeded:" + nodeId);
                eventExecutionIds.add(executionId);
                succeededOutputs.add(output);
            }

            @Override
            public void workflowFinished(String executionId, ExecutionResult result) {
                events.add("workflowFinished");
                eventExecutionIds.add(executionId);
                finishedResult.set(result);
            }
        };
        Node source = node("source", new SeedOperator());
        Node target = node("target", new SuffixOperator());
        Dag dag = Dag.builder()
                .nodes(source, target)
                .edge(Edge.from(source).to(target))
                .build();

        try (DagEngine engine = DagEngine.builder().listener(listener).build()) {
            ExecutionHandle handle = engine.execute(dag);
            ExecutionResult result = handle.await();

            assertEquals(
                    List.of(
                            "workflowStarted",
                            "nodeStarted:source",
                            "nodeSucceeded:source",
                            "nodeStarted:target",
                            "nodeSucceeded:target",
                            "workflowFinished"),
                    events);
            for (String executionId : eventExecutionIds) {
                assertEquals(handle.executionId(), executionId);
            }
            assertEquals(List.of("seed", "seed-suffix"), succeededOutputs);
            assertSame(result, finishedResult.get());
            assertEquals(Status.SUCCEEDED, result.status());
        }
    }

    @Test
    void nodeFailureEmitsNodeFailedWithFailureBeforeWorkflowFinished() throws Exception {
        List<String> events = Collections.synchronizedList(new ArrayList<>());
        AtomicReference<Throwable> failedFailure = new AtomicReference<>();
        AtomicReference<ExecutionResult> finishedResult = new AtomicReference<>();
        ExecutionListener listener = new ExecutionListener() {
            @Override
            public void workflowStarted(String executionId) {
                events.add("workflowStarted");
            }

            @Override
            public void nodeStarted(String executionId, String nodeId) {
                events.add("nodeStarted:" + nodeId);
            }

            @Override
            public void nodeFailed(String executionId, String nodeId, Throwable failure) {
                events.add("nodeFailed:" + nodeId);
                failedFailure.set(failure);
            }

            @Override
            public void workflowFinished(String executionId, ExecutionResult result) {
                events.add("workflowFinished");
                finishedResult.set(result);
            }
        };
        FailingOperator operator = new FailingOperator();
        Dag dag = Dag.builder().node(node("failing", operator)).build();

        try (DagEngine engine = DagEngine.builder().listener(listener).build()) {
            ExecutionResult result = engine.execute(dag).await();

            assertEquals(
                    List.of(
                            "workflowStarted",
                            "nodeStarted:failing",
                            "nodeFailed:failing",
                            "workflowFinished"),
                    events);
            assertSame(operator.failure, failedFailure.get());
            assertSame(result, finishedResult.get());
            assertEquals(Status.FAILED, result.status());
        }
    }
}
