package dag;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DagValidationTest {

    static class NoAnnotatedMethodOperator implements Operator {
        public String execute() {
            return "not an entry point";
        }
    }

    static class TwoExecuteMethodsOperator implements Operator {
        @OpExecute
        public String first() {
            return "first";
        }

        @OpExecute
        public String second() {
            return "second";
        }
    }

    static class NoArgOperator implements Operator {
        @OpExecute
        public String execute() {
            return "ok";
        }
    }

    private static Node node(String id) {
        return Node.builder().id(id).operator(new NoArgOperator()).build();
    }

    @Test
    void emptyDagIsRejected() {
        DagValidationException exception =
                assertThrows(DagValidationException.class, () -> Dag.builder().build());

        assertTrue(exception.getMessage().contains("at least one node"),
                exception.getMessage());
    }

    @Test
    void nodeWithBlankIdIsRejected() {
        Node blank = Node.builder().id("  ").operator(new NoArgOperator()).build();

        DagValidationException exception =
                assertThrows(DagValidationException.class, () -> Dag.builder().node(blank).build());

        assertTrue(exception.getMessage().toLowerCase().contains("id"), exception.getMessage());
    }

    @Test
    void nodeWithNullIdIsRejected() {
        Node missingId = Node.builder().operator(new NoArgOperator()).build();

        assertThrows(DagValidationException.class, () -> Dag.builder().node(missingId).build());
    }

    @Test
    void duplicateNodeIdsAreRejected() {
        DagValidationException exception = assertThrows(DagValidationException.class,
                () -> Dag.builder().node(node("dup")).node(node("dup")).build());

        assertTrue(exception.getMessage().contains("dup"), exception.getMessage());
    }

    @Test
    void nodeWithoutOperatorIsRejected() {
        Node unbound = Node.builder().id("unbound").build();

        DagValidationException exception =
                assertThrows(DagValidationException.class, () -> Dag.builder().node(unbound).build());

        assertTrue(exception.getMessage().contains("unbound"), exception.getMessage());
    }

    @Test
    void operatorWithoutOpExecuteMethodIsRejected() {
        Node node = Node.builder().id("bad").operator(new NoAnnotatedMethodOperator()).build();

        DagValidationException exception =
                assertThrows(DagValidationException.class, () -> Dag.builder().node(node).build());

        assertTrue(exception.getMessage().contains("bad"), exception.getMessage());
        assertTrue(exception.getMessage().contains("@OpExecute"), exception.getMessage());
    }

    @Test
    void operatorWithMultipleOpExecuteMethodsIsRejected() {
        Node node = Node.builder().id("bad").operator(new TwoExecuteMethodsOperator()).build();

        DagValidationException exception =
                assertThrows(DagValidationException.class, () -> Dag.builder().node(node).build());

        assertTrue(exception.getMessage().contains("bad"), exception.getMessage());
        assertTrue(exception.getMessage().contains("@OpExecute"), exception.getMessage());
    }

    @Test
    void edgeWithUnknownFromNodeIsRejected() {
        Node known = node("known");
        Node unknown = node("unknown");
        DagValidationException exception = assertThrows(DagValidationException.class,
                () -> Dag.builder().node(known).edge(Edge.from(unknown).to(known)).build());

        assertTrue(exception.getMessage().contains("unknown"), exception.getMessage());
    }

    @Test
    void edgeWithUnknownToNodeIsRejected() {
        Node known = node("known");
        Node unknown = node("unknown");
        DagValidationException exception = assertThrows(DagValidationException.class,
                () -> Dag.builder().node(known).edge(Edge.from(known).to(unknown)).build());

        assertTrue(exception.getMessage().contains("unknown"), exception.getMessage());
    }

    @Test
    void selfLoopIsRejected() {
        Node a = node("a");
        DagValidationException exception = assertThrows(DagValidationException.class,
                () -> Dag.builder().node(a).edge(Edge.from(a).to(a)).build());

        assertTrue(exception.getMessage().contains("a"), exception.getMessage());
    }

    @Test
    void cycleIsRejected() {
        Node a = node("a");
        Node b = node("b");
        Node c = node("c");
        DagValidationException exception = assertThrows(DagValidationException.class,
                () -> Dag.builder()
                        .nodes(a, b, c)
                        .edges(Edge.from(a).to(b), Edge.from(b).to(c), Edge.from(c).to(a))
                        .build());

        assertTrue(exception.getMessage().toLowerCase().contains("cycle"), exception.getMessage());
    }

    @Test
    void maxParallelismIsOptionalAndPreservedByBuild() {
        Node a = node("a");

        Dag unlimited = Dag.builder().node(a).build();
        Dag limited = Dag.builder().node(a).maxParallelism(3).build();

        assertTrue(unlimited.maxParallelism().isEmpty());
        assertEquals(3, limited.maxParallelism().getAsInt());
    }

    @Test
    void nonPositiveMaxParallelismIsRejected() {
        Node a = node("a");

        DagValidationException zero = assertThrows(DagValidationException.class,
                () -> Dag.builder().node(a).maxParallelism(0).build());
        DagValidationException negative = assertThrows(DagValidationException.class,
                () -> Dag.builder().node(a).maxParallelism(-2).build());

        assertTrue(zero.getMessage().contains("maxParallelism"), zero.getMessage());
        assertTrue(negative.getMessage().contains("maxParallelism"), negative.getMessage());
    }

    @Test
    void builtDagIsImmutableAndUnaffectedByLaterBuilderChanges() throws Exception {
        Node a = node("a");
        Node b = node("b");
        Dag.Builder builder = Dag.builder().node(a);
        Dag dag = builder.build();
        builder.node(b).edge(Edge.from(a).to(b));

        assertEquals(1, dag.nodes().size());
        assertTrue(dag.edges().isEmpty());
        assertThrows(UnsupportedOperationException.class, () -> dag.nodes().add(b));
        assertThrows(UnsupportedOperationException.class,
                () -> dag.edges().add(Edge.from(a).to(b)));

        ExecutionResult result = DagEngine.builder().build().execute(dag).await();
        assertEquals(Status.SUCCEEDED, result.status());
        assertEquals(Status.SUCCEEDED, result.nodeStatus("a"));
        assertThrows(IllegalArgumentException.class, () -> result.nodeStatus("b"));
    }
}
