package dag;

/**
 * A directed data edge from one node to another: the source node's output is passed to the target
 * node's input.
 */
public final class Edge {

    private final Node from;
    private final Node to;

    private Edge(Node from, Node to) {
        this.from = from;
        this.to = to;
    }

    public static Builder from(Node from) {
        return new Builder(from);
    }

    public Node from() {
        return from;
    }

    public Node to() {
        return to;
    }

    public static final class Builder {
        private final Node from;
        private Node to;

        private Builder(Node from) {
            this.from = from;
        }

        public Edge to(Node to) {
            return new Edge(from, to);
        }
    }
}
