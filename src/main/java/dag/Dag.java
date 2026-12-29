package dag;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;

/**
 * An immutable workflow definition: ID/name, a set of nodes connected by an ordered list of edges,
 * and an optional parallelism limit.
 *
 * <p>Instances are created through {@link #builder()}. {@link Builder#build()} validates the
 * definition and freezes it so that the same {@code Dag} can be executed repeatedly and
 * concurrently.
 */
public final class Dag {

    private final String id;
    private final String name;
    private final List<Node> nodes;
    private final List<Edge> edges;
    private final Map<String, Method> executeMethods;
    private final Map<String, Method> fallbackMethods;
    private final Integer maxParallelism;

    private Dag(String id, String name, List<Node> nodes, List<Edge> edges,
                Map<String, Method> executeMethods, Map<String, Method> fallbackMethods,
                Integer maxParallelism) {
        this.id = id;
        this.name = name;
        this.nodes = Collections.unmodifiableList(new ArrayList<>(nodes));
        this.edges = Collections.unmodifiableList(new ArrayList<>(edges));
        this.executeMethods = Collections.unmodifiableMap(new LinkedHashMap<>(executeMethods));
        this.fallbackMethods = Collections.unmodifiableMap(new LinkedHashMap<>(fallbackMethods));
        this.maxParallelism = maxParallelism;
    }

    public static Builder builder() {
        return new Builder();
    }

    /**
     * Optional ID identifying this workflow definition, when configured on the builder.
     */
    public Optional<String> id() {
        return Optional.ofNullable(id);
    }

    /**
     * Optional display name of this workflow definition, when configured on the builder.
     */
    public Optional<String> name() {
        return Optional.ofNullable(name);
    }

    public List<Node> nodes() {
        return nodes;
    }

    public List<Edge> edges() {
        return edges;
    }

    /**
     * Maximum number of nodes allowed to be RUNNING at the same time within one execution, or
     * empty when no explicit limit was configured.
     */
    public OptionalInt maxParallelism() {
        return maxParallelism == null ? OptionalInt.empty() : OptionalInt.of(maxParallelism);
    }

    Method executeMethod(String nodeId) {
        return executeMethods.get(nodeId);
    }

    Method fallbackMethod(String nodeId) {
        return fallbackMethods.get(nodeId);
    }

    public static final class Builder {
        private String id;
        private String name;
        private final List<Node> nodes = new ArrayList<>();
        private final List<Edge> edges = new ArrayList<>();
        private Integer maxParallelism;

        private Builder() {
        }

        /**
         * Sets an optional ID/name identifying the workflow definition; {@code null} leaves the
         * definition without an ID.
         */
        public Builder id(String id) {
            this.id = id;
            return this;
        }

        /**
         * Sets an optional display name for the workflow definition; {@code null} leaves the
         * definition without a name.
         */
        public Builder name(String name) {
            this.name = name;
            return this;
        }

        public Builder maxParallelism(int maxParallelism) {
            this.maxParallelism = maxParallelism;
            return this;
        }

        public Builder node(Node node) {
            nodes.add(node);
            return this;
        }

        public Builder nodes(Node... nodes) {
            Collections.addAll(this.nodes, nodes);
            return this;
        }

        public Builder edge(Edge edge) {
            edges.add(edge);
            return this;
        }

        public Builder edges(Edge... edges) {
            Collections.addAll(this.edges, edges);
            return this;
        }

        public Dag build() {
            DagValidator.Validated validated =
                    DagValidator.validate(nodes, edges, maxParallelism);
            return new Dag(id, name, nodes, edges, validated.executeMethods(),
                    validated.fallbackMethods(), maxParallelism);
        }
    }
}
