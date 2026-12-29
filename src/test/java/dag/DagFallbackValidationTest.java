package dag;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DagFallbackValidationTest {

    static class MatchingFallbackOperator implements Operator {
        @OpExecute
        public String execute() {
            return "main";
        }

        @OpFallback
        public String fallback() {
            return "fallback";
        }
    }

    static class TwoFallbackMethodsOperator implements Operator {
        @OpExecute
        public String execute() {
            return "main";
        }

        @OpFallback
        public String firstFallback() {
            return "a";
        }

        @OpFallback
        public String secondFallback() {
            return "b";
        }
    }

    static class PrivateFallbackOperator implements Operator {
        @OpExecute
        public String execute() {
            return "main";
        }

        @OpFallback
        private String fallback() {
            return "fb";
        }
    }

    static class PackagePrivateFallbackOperator implements Operator {
        @OpExecute
        public String execute() {
            return "main";
        }

        @OpFallback
        String fallback() {
            return "fb";
        }
    }

    static class ProtectedFallbackOperator implements Operator {
        @OpExecute
        public String execute() {
            return "main";
        }

        @OpFallback
        protected String fallback() {
            return "fb";
        }
    }

    static class ZeroArgStringOperator implements Operator {
        @OpExecute
        public String execute() {
            return "source";
        }
    }

    static class TwoSourceOperator implements Operator {
        @OpExecute
        public Integer execute() {
            return 1;
        }
    }

    static class StringListSourceOperator implements Operator {
        @OpExecute
        public List<String> execute() {
            return List.of("a");
        }
    }

    static class FallbackWithDifferentParameterCountOperator implements Operator {
        @OpExecute
        public String execute(String value) {
            return value;
        }

        @OpFallback
        public String fallback() {
            return "fb";
        }
    }

    static class FallbackWithDifferentParameterTypeOperator implements Operator {
        @OpExecute
        public String execute(String value) {
            return value;
        }

        @OpFallback
        public String fallback(Integer value) {
            return "fb" + value;
        }
    }

    static class FallbackWithSwappedParametersOperator implements Operator {
        @OpExecute
        public String execute(String label, Integer count) {
            return label + count;
        }

        @OpFallback
        public String fallback(Integer count, String label) {
            return count + label;
        }
    }

    static class FallbackWithSubtypeParameterOperator implements Operator {
        @OpExecute
        public String execute(String value) {
            return value;
        }

        @OpFallback
        public String fallback(CharSequence value) {
            return "fb" + value;
        }
    }

    static class FallbackWithDifferentGenericParameterOperator implements Operator {
        @OpExecute
        public String execute(List<String> values) {
            return values.toString();
        }

        @OpFallback
        public String fallback(List<Integer> values) {
            return "fb" + values;
        }
    }

    static class FallbackWithDifferentReturnTypeOperator implements Operator {
        @OpExecute
        public String execute() {
            return "main";
        }

        @OpFallback
        public Integer fallback() {
            return 1;
        }
    }

    static class FallbackReturningVoidOperator implements Operator {
        @OpExecute
        public String execute() {
            return "main";
        }

        @OpFallback
        public void fallback() {
        }
    }

    private static Node node(String id, Operator operator) {
        return Node.builder().id(id).operator(operator).build();
    }

    private static DagValidationException buildRejected(Node node) {
        return assertThrows(DagValidationException.class,
                () -> Dag.builder().node(node).build());
    }

    @Test
    void publicFallbackWithMatchingSignatureIsAccepted() {
        Node node = node("node", new MatchingFallbackOperator());

        assertDoesNotThrow(() -> Dag.builder().node(node).build());
    }

    @Test
    void operatorWithoutFallbackIsAccepted() {
        Node node = node("source", new ZeroArgStringOperator());

        assertDoesNotThrow(() -> Dag.builder().node(node).build());
    }

    @Test
    void multipleFallbackMethodsAreRejected() {
        DagValidationException exception = buildRejected(node("bad", new TwoFallbackMethodsOperator()));

        assertTrue(exception.getMessage().contains("bad"), exception.getMessage());
        assertTrue(exception.getMessage().contains("@OpFallback"), exception.getMessage());
    }

    @Test
    void privateFallbackMethodIsRejected() {
        DagValidationException exception = buildRejected(node("bad", new PrivateFallbackOperator()));

        assertTrue(exception.getMessage().contains("bad"), exception.getMessage());
        assertTrue(exception.getMessage().contains("@OpFallback"), exception.getMessage());
        assertTrue(exception.getMessage().toLowerCase().contains("public"), exception.getMessage());
    }

    @Test
    void packagePrivateFallbackMethodIsRejected() {
        DagValidationException exception =
                buildRejected(node("bad", new PackagePrivateFallbackOperator()));

        assertTrue(exception.getMessage().contains("bad"), exception.getMessage());
        assertTrue(exception.getMessage().contains("@OpFallback"), exception.getMessage());
    }

    @Test
    void protectedFallbackMethodIsRejected() {
        DagValidationException exception = buildRejected(node("bad", new ProtectedFallbackOperator()));

        assertTrue(exception.getMessage().contains("bad"), exception.getMessage());
        assertTrue(exception.getMessage().contains("@OpFallback"), exception.getMessage());
    }

    @Test
    void fallbackWithDifferentParameterCountIsRejected() {
        Node source = node("source", new ZeroArgStringOperator());
        Node target = node("target", new FallbackWithDifferentParameterCountOperator());

        DagValidationException exception = assertThrows(DagValidationException.class,
                () -> Dag.builder().nodes(source, target)
                        .edge(Edge.from(source).to(target)).build());

        assertTrue(exception.getMessage().contains("target"), exception.getMessage());
        assertTrue(exception.getMessage().contains("@OpFallback"), exception.getMessage());
    }

    @Test
    void fallbackWithDifferentParameterTypeIsRejected() {
        Node source = node("source", new ZeroArgStringOperator());
        Node target = node("target", new FallbackWithDifferentParameterTypeOperator());

        DagValidationException exception = assertThrows(DagValidationException.class,
                () -> Dag.builder().nodes(source, target)
                        .edge(Edge.from(source).to(target)).build());

        assertTrue(exception.getMessage().contains("target"), exception.getMessage());
        assertTrue(exception.getMessage().contains("@OpFallback"), exception.getMessage());
    }

    @Test
    void fallbackWithSwappedParameterTypesIsRejected() {
        Node labelSource = node("labelSource", new ZeroArgStringOperator());
        Node countSource = node("countSource", new TwoSourceOperator());
        Node target = node("target", new FallbackWithSwappedParametersOperator());

        DagValidationException exception = assertThrows(DagValidationException.class,
                () -> Dag.builder().nodes(labelSource, countSource, target)
                        .edges(Edge.from(labelSource).to(target), Edge.from(countSource).to(target))
                        .build());

        assertTrue(exception.getMessage().contains("target"), exception.getMessage());
        assertTrue(exception.getMessage().contains("@OpFallback"), exception.getMessage());
    }

    @Test
    void fallbackWithSubtypeParameterIsRejected() {
        Node source = node("source", new ZeroArgStringOperator());
        Node target = node("target", new FallbackWithSubtypeParameterOperator());

        DagValidationException exception = assertThrows(DagValidationException.class,
                () -> Dag.builder().nodes(source, target)
                        .edge(Edge.from(source).to(target)).build());

        assertTrue(exception.getMessage().contains("target"), exception.getMessage());
        assertTrue(exception.getMessage().contains("@OpFallback"), exception.getMessage());
    }

    @Test
    void fallbackWithDifferentGenericParameterIsRejected() {
        Node source = node("source", new StringListSourceOperator());
        Node target = node("target", new FallbackWithDifferentGenericParameterOperator());

        DagValidationException exception = assertThrows(DagValidationException.class,
                () -> Dag.builder().nodes(source, target)
                        .edge(Edge.from(source).to(target)).build());

        assertTrue(exception.getMessage().contains("target"), exception.getMessage());
        assertTrue(exception.getMessage().contains("@OpFallback"), exception.getMessage());
    }

    @Test
    void fallbackWithDifferentReturnTypeIsRejected() {
        DagValidationException exception =
                buildRejected(node("target", new FallbackWithDifferentReturnTypeOperator()));

        assertTrue(exception.getMessage().contains("target"), exception.getMessage());
        assertTrue(exception.getMessage().contains("@OpFallback"), exception.getMessage());
    }

    @Test
    void fallbackWithVoidReturnForNonVoidExecuteIsRejected() {
        DagValidationException exception =
                buildRejected(node("target", new FallbackReturningVoidOperator()));

        assertTrue(exception.getMessage().contains("target"), exception.getMessage());
        assertTrue(exception.getMessage().contains("@OpFallback"), exception.getMessage());
    }
}
