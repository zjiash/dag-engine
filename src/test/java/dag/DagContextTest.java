package dag;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

class DagContextTest {

    static class OrderContext implements Context {
        final String orderId;

        OrderContext(String orderId) {
            this.orderId = orderId;
        }
    }

    static class OtherContext implements Context {
    }

    @Test
    void currentIsNullOutsideExecutionAndTypedAccessThrowsIllegalStateException() {
        assertNull(Contexts.current());
        assertThrows(IllegalStateException.class, () -> Contexts.current(OrderContext.class));
    }
}
