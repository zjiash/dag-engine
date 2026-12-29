package dag;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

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

    static class StringOperator implements Operator {
        @OpExecute
        public String execute() {
            return "text";
        }
    }

    static class IntegerOperator implements Operator {
        @OpExecute
        public Integer execute() {
            return 1;
        }
    }

    static class OneStringParamOperator implements Operator {
        @OpExecute
        public String execute(String value) {
            return value;
        }
    }

    static class TwoParamOperator implements Operator {
        @OpExecute
        public String execute(String label, Integer count) {
            return label + count;
        }
    }

    static class TwoStringParamOperator implements Operator {
        @OpExecute
        public String execute(String first, String second) {
            return first + second;
        }
    }

    static class StringToListParamOperator implements Operator {
        @OpExecute
        public String execute(List<String> values) {
            return String.join(",", values);
        }
    }

    static class NumberParamOperator implements Operator {
        final AtomicReference<Number> received = new AtomicReference<>();

        @OpExecute
        public String execute(Number value) {
            received.set(value);
            return "n=" + value;
        }
    }

    static class IntegerToListParamOperator implements Operator {
        @OpExecute
        public String execute(List<Integer> values) {
            return values.toString();
        }
    }

    static class NumberListParamOperator implements Operator {
        @OpExecute
        public String execute(List<Number> values) {
            return values.toString();
        }
    }

    static class IntegerListOperator implements Operator {
        @OpExecute
        public List<Integer> execute() {
            return List.of(1, 2);
        }
    }

    static class StringListOperator implements Operator {
        @OpExecute
        public List<String> execute() {
            return List.of("a", "b");
        }
    }

    static class ArrayListStringOperator implements Operator {
        @OpExecute
        public ArrayList<String> execute() {
            return new ArrayList<>(List.of("a", "b"));
        }
    }

    static class VoidOperator implements Operator {
        @OpExecute
        public void execute() {
        }
    }

    static class VoidParamOperator implements Operator {
        @OpExecute
        public void execute(String value) {
        }
    }

    static class OperatorWithHelpers implements Operator {
        final AtomicInteger helperCalls = new AtomicInteger();

        @OpExecute
        public String execute() {
            return "entry";
        }

        public String helper() {
            helperCalls.incrementAndGet();
            return "helper";
        }

        public Integer anotherHelper(Integer value) {
            helperCalls.incrementAndGet();
            return value;
        }

        public void voidHelper(String value) {
            helperCalls.incrementAndGet();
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
    void nodeWithFewerIncomingEdgesThanParametersIsRejected() {
        Node source = Node.builder().id("source").operator(new StringOperator()).build();
        Node target = Node.builder().id("target").operator(new TwoParamOperator()).build();

        DagValidationException exception = assertThrows(DagValidationException.class,
                () -> Dag.builder()
                        .nodes(source, target)
                        .edge(Edge.from(source).to(target))
                        .build());

        String message = exception.getMessage();
        assertTrue(message.contains("target"), message);
        assertTrue(message.contains("execute"), message);
        assertTrue(message.contains("2"), message);
        assertTrue(message.contains("1"), message);
        assertTrue(message.toLowerCase().contains("edge"), message);
    }

    @Test
    void nodeWithMoreIncomingEdgesThanParametersIsRejected() {
        Node source = Node.builder().id("source").operator(new StringOperator()).build();
        Node target = Node.builder().id("target").operator(new OneStringParamOperator()).build();

        DagValidationException exception = assertThrows(DagValidationException.class,
                () -> Dag.builder()
                        .nodes(source, target)
                        .edges(Edge.from(source).to(target), Edge.from(source).to(target))
                        .build());

        String message = exception.getMessage();
        assertTrue(message.contains("target"), message);
        assertTrue(message.contains("execute"), message);
        assertTrue(message.contains("1"), message);
        assertTrue(message.contains("2"), message);
        assertTrue(message.toLowerCase().contains("edge"), message);
    }

    @Test
    void sourceNodeWithParametersIsRejected() {
        Node source = Node.builder().id("source").operator(new OneStringParamOperator()).build();

        DagValidationException exception =
                assertThrows(DagValidationException.class, () -> Dag.builder().node(source).build());

        String message = exception.getMessage();
        assertTrue(message.contains("source"), message);
        assertTrue(message.contains("execute"), message);
        assertTrue(message.contains("0"), message);
        assertTrue(message.toLowerCase().contains("edge"), message);
    }

    @Test
    void edgeWithIncompatibleRawTypesIsRejected() {
        Node from = Node.builder().id("from").operator(new IntegerOperator()).build();
        Node to = Node.builder().id("to").operator(new OneStringParamOperator()).build();

        DagValidationException exception = assertThrows(DagValidationException.class,
                () -> Dag.builder().nodes(from, to).edge(Edge.from(from).to(to)).build());

        String message = exception.getMessage();
        assertTrue(message.contains("from"), message);
        assertTrue(message.contains("to"), message);
        assertTrue(message.contains("->"), message);
        assertTrue(message.contains("execute"), message);
        assertTrue(message.contains("java.lang.Integer"), message);
        assertTrue(message.contains("java.lang.String"), message);
    }

    @Test
    void assignableSubtypeOutputIsAccepted() throws Exception {
        Node from = Node.builder().id("from").operator(new IntegerOperator()).build();
        NumberParamOperator consumer = new NumberParamOperator();
        Node to = Node.builder().id("to").operator(consumer).build();
        Dag dag = Dag.builder().nodes(from, to).edge(Edge.from(from).to(to)).build();

        ExecutionResult result = DagEngine.builder().build().execute(dag).await();

        assertEquals(Status.SUCCEEDED, result.status());
        assertEquals("n=1", result.output("to", String.class));
        assertEquals(1, consumer.received.get());
    }

    @Test
    void edgeWithMismatchedGenericTypeArgumentsIsRejected() {
        Node from = Node.builder().id("from").operator(new StringListOperator()).build();
        Node to = Node.builder().id("to").operator(new IntegerToListParamOperator()).build();

        DagValidationException exception = assertThrows(DagValidationException.class,
                () -> Dag.builder().nodes(from, to).edge(Edge.from(from).to(to)).build());

        String message = exception.getMessage();
        assertTrue(message.contains("from"), message);
        assertTrue(message.contains("to"), message);
        assertTrue(message.contains("->"), message);
        assertTrue(message.contains("execute"), message);
        assertTrue(message.contains("java.util.List<java.lang.String>"), message);
        assertTrue(message.contains("java.util.List<java.lang.Integer>"), message);
    }

    @Test
    void edgeWithMatchingGenericTypeArgumentsIsAccepted() throws Exception {
        Node from = Node.builder().id("from").operator(new StringListOperator()).build();
        Node to = Node.builder().id("to").operator(new StringToListParamOperator()).build();
        Dag dag = Dag.builder().nodes(from, to).edge(Edge.from(from).to(to)).build();

        ExecutionResult result = DagEngine.builder().build().execute(dag).await();

        assertEquals(Status.SUCCEEDED, result.status());
        assertEquals("a,b", result.output("to", String.class));
    }

    @Test
    void subtypeParameterizedOutputWithMatchingArgumentsIsAccepted() throws Exception {
        Node from = Node.builder().id("from").operator(new ArrayListStringOperator()).build();
        Node to = Node.builder().id("to").operator(new StringToListParamOperator()).build();
        Dag dag = Dag.builder().nodes(from, to).edge(Edge.from(from).to(to)).build();

        ExecutionResult result = DagEngine.builder().build().execute(dag).await();

        assertEquals("a,b", result.output("to", String.class));
    }

    @Test
    void genericArgumentsAreNotCovariant() {
        Node from = Node.builder().id("from").operator(new IntegerListOperator()).build();
        Node to = Node.builder().id("to").operator(new NumberListParamOperator()).build();

        DagValidationException exception = assertThrows(DagValidationException.class,
                () -> Dag.builder().nodes(from, to).edge(Edge.from(from).to(to)).build());

        String message = exception.getMessage();
        assertTrue(message.contains("java.util.List<java.lang.Integer>"), message);
        assertTrue(message.contains("java.util.List<java.lang.Number>"), message);
    }

    @Test
    void voidNodeWithOutgoingEdgeIsRejected() {
        Node producer = Node.builder().id("producer").operator(new VoidOperator()).build();
        Node consumer = Node.builder().id("consumer").operator(new OneStringParamOperator()).build();

        DagValidationException exception = assertThrows(DagValidationException.class,
                () -> Dag.builder()
                        .nodes(producer, consumer)
                        .edge(Edge.from(producer).to(consumer))
                        .build());

        String message = exception.getMessage();
        assertTrue(message.contains("producer"), message);
        assertTrue(message.contains("execute"), message);
        assertTrue(message.contains("void"), message);
        assertTrue(message.toLowerCase().contains("outgoing edge"), message);
    }

    @Test
    void voidSinkNodeWithoutOutgoingEdgesIsAccepted() throws Exception {
        Node sink = Node.builder().id("sink").operator(new VoidOperator()).build();
        Dag dag = Dag.builder().node(sink).build();

        ExecutionResult result = DagEngine.builder().build().execute(dag).await();

        assertEquals(Status.SUCCEEDED, result.status());
        assertEquals(Status.SUCCEEDED, result.nodeStatus("sink"));
    }

    @Test
    void duplicateEdgesBetweenSameNodePairAreAllowedWhenParametersMatch() throws Exception {
        Node source = Node.builder().id("source").operator(new StringOperator()).build();
        Node target = Node.builder().id("target").operator(new TwoStringParamOperator()).build();
        Dag dag = Dag.builder()
                .nodes(source, target)
                .edges(Edge.from(source).to(target), Edge.from(source).to(target))
                .build();

        ExecutionResult result = DagEngine.builder().build().execute(dag).await();

        assertEquals(Status.SUCCEEDED, result.status());
        assertEquals("texttext", result.output("target", String.class));
    }

    @Test
    void positionalTypesAreCheckedInEdgeListOrder() {
        Node stringSource = Node.builder().id("stringSource").operator(new StringOperator()).build();
        Node integerSource = Node.builder().id("integerSource").operator(new IntegerOperator()).build();
        Node target = Node.builder().id("target").operator(new TwoParamOperator()).build();

        DagValidationException exception = assertThrows(DagValidationException.class,
                () -> Dag.builder()
                        .nodes(stringSource, integerSource, target)
                        .edges(Edge.from(integerSource).to(target), Edge.from(stringSource).to(target))
                        .build());

        String message = exception.getMessage();
        assertTrue(message.contains("integerSource"), message);
        assertTrue(message.contains("target"), message);
        assertTrue(message.contains("->"), message);
        assertTrue(message.contains("java.lang.Integer"), message);
        assertTrue(message.contains("java.lang.String"), message);
    }

    @Test
    void positionalTypesAcceptEdgesThatMatchInEdgeListOrder() throws Exception {
        Node stringSource = Node.builder().id("stringSource").operator(new StringOperator()).build();
        Node integerSource = Node.builder().id("integerSource").operator(new IntegerOperator()).build();
        Node target = Node.builder().id("target").operator(new TwoParamOperator()).build();
        Dag dag = Dag.builder()
                .nodes(integerSource, target, stringSource)
                .edges(Edge.from(stringSource).to(target), Edge.from(integerSource).to(target))
                .build();

        ExecutionResult result = DagEngine.builder().build().execute(dag).await();

        assertEquals("text1", result.output("target", String.class));
    }

    @Test
    void unannotatedHelperMethodsAreNotTreatedAsEntryPoints() throws Exception {
        OperatorWithHelpers operator = new OperatorWithHelpers();
        Node node = Node.builder().id("helperNode").operator(operator).build();
        Dag dag = Dag.builder().node(node).build();

        ExecutionResult result = DagEngine.builder().build().execute(dag).await();

        assertEquals(Status.SUCCEEDED, result.status());
        assertEquals("entry", result.output("helperNode", String.class));
        assertEquals(0, operator.helperCalls.get());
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
