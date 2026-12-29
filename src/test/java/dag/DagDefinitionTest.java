package dag;

import org.junit.jupiter.api.Test;

import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DagDefinitionTest {

    static class ConstantOperator implements Operator {
        @OpExecute
        public String execute() {
            return "ok";
        }
    }

    private static Node node() {
        return Node.builder().id("node").operator(new ConstantOperator()).build();
    }

    @Test
    void dagIdAndNameAreOptional() {
        Dag dag = Dag.builder().node(node()).build();

        assertTrue(dag.id().isEmpty());
        assertTrue(dag.name().isEmpty());
    }

    @Test
    void dagIdAndNameArePreservedByBuild() {
        Dag dag = Dag.builder()
                .id("orders")
                .name("Order processing")
                .node(node())
                .build();

        assertEquals(Optional.of("orders"), dag.id());
        assertEquals(Optional.of("Order processing"), dag.name());
    }

    @Test
    void dagIdAndNameAreIndependent() {
        Dag withIdOnly = Dag.builder().id("only-id").node(node()).build();
        assertEquals(Optional.of("only-id"), withIdOnly.id());
        assertTrue(withIdOnly.name().isEmpty());

        Dag withNameOnly = Dag.builder().name("Only name").node(node()).build();
        assertTrue(withNameOnly.id().isEmpty());
        assertEquals(Optional.of("Only name"), withNameOnly.name());
    }
}
