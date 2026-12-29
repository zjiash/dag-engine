package dag;

import java.time.Duration;
import java.util.Optional;

/**
 * A node in a {@link Dag}: a unique, non-empty ID bound to an {@link Operator} instance and an
 * optional per-node timeout.
 */
public final class Node {

    private final String id;
    private final Operator operator;
    private final Duration timeout;

    private Node(String id, Operator operator, Duration timeout) {
        this.id = id;
        this.operator = operator;
        this.timeout = timeout;
    }

    public static Builder builder() {
        return new Builder();
    }

    public String id() {
        return id;
    }

    public Operator operator() {
        return operator;
    }

    /**
     * Optional timeout budget for each attempt of this node: the {@link OpExecute} method and its
     * {@link OpFallback} method each get their own full budget. Empty when no timeout is
     * configured, in which case the node runs until it completes.
     */
    public Optional<Duration> timeout() {
        return Optional.ofNullable(timeout);
    }

    public static final class Builder {
        private String id;
        private Operator operator;
        private Duration timeout;

        private Builder() {
        }

        public Builder id(String id) {
            this.id = id;
            return this;
        }

        public Builder operator(Operator operator) {
            this.operator = operator;
            return this;
        }

        /**
         * Sets the per-attempt timeout for this node; {@code null} leaves the node without a
         * timeout.
         */
        public Builder timeout(Duration timeout) {
            this.timeout = timeout;
            return this;
        }

        public Node build() {
            return new Node(id, operator, timeout);
        }
    }
}
