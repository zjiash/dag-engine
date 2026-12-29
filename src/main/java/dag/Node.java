package dag;

/**
 * A node in a {@link Dag}: a unique, non-empty ID bound to an {@link Operator} instance.
 */
public final class Node {

    private final String id;
    private final Operator operator;

    private Node(String id, Operator operator) {
        this.id = id;
        this.operator = operator;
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

    public static final class Builder {
        private String id;
        private Operator operator;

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

        public Node build() {
            return new Node(id, operator);
        }
    }
}
