package dag;

import java.lang.reflect.Method;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import java.util.Set;

/**
 * An immutable workflow definition: nodes connected by an ordered list of edges.
 *
 * <p>Instances are created through {@link #builder()}. {@link Builder#build()} validates the
 * definition and freezes it so that the same {@code Dag} can be executed repeatedly and
 * concurrently.
 */
public final class Dag {

    private final List<Node> nodes;
    private final List<Edge> edges;
    private final Map<String, Method> executeMethods;
    private final List<Node> topologicalOrder;
    private final Integer maxParallelism;

    private Dag(List<Node> nodes, List<Edge> edges, Map<String, Method> executeMethods,
                List<Node> topologicalOrder, Integer maxParallelism) {
        this.nodes = Collections.unmodifiableList(new ArrayList<>(nodes));
        this.edges = Collections.unmodifiableList(new ArrayList<>(edges));
        this.executeMethods = Collections.unmodifiableMap(new LinkedHashMap<>(executeMethods));
        this.topologicalOrder = Collections.unmodifiableList(new ArrayList<>(topologicalOrder));
        this.maxParallelism = maxParallelism;
    }

    public static Builder builder() {
        return new Builder();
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

    List<Node> topologicalOrder() {
        return topologicalOrder;
    }

    /**
     * Incoming edges of the node with the given ID, in edge-list order.
     */
    List<Edge> incomingEdges(String nodeId) {
        List<Edge> incoming = new ArrayList<>();
        for (Edge edge : edges) {
            if (edge.to().id().equals(nodeId)) {
                incoming.add(edge);
            }
        }
        return incoming;
    }

    private static Method findSingleExecuteMethod(Node node) {
        Method found = null;
        for (Method method : node.operator().getClass().getMethods()) {
            if (method.isAnnotationPresent(OpExecute.class) && !method.isBridge() && !method.isSynthetic()) {
                if (found != null) {
                    throw new DagValidationException("Node '" + node.id() + "': operator "
                            + node.operator().getClass().getName()
                            + " must have exactly one public @OpExecute method, found multiple: "
                            + found.getName() + ", " + method.getName());
                }
                found = method;
            }
        }
        if (found == null) {
            throw new DagValidationException("Node '" + node.id() + "': operator "
                    + node.operator().getClass().getName()
                    + " must have exactly one public @OpExecute method, found none");
        }
        found.trySetAccessible();
        return found;
    }

    private static List<Node> topologicalOrder(List<Node> nodes, List<Edge> edges) {
        Map<String, Integer> inDegree = new LinkedHashMap<>();
        Map<String, List<String>> successors = new LinkedHashMap<>();
        for (Node node : nodes) {
            inDegree.put(node.id(), 0);
            successors.put(node.id(), new ArrayList<>());
        }
        for (Edge edge : edges) {
            inDegree.merge(edge.to().id(), 1, Integer::sum);
            successors.get(edge.from().id()).add(edge.to().id());
        }
        Deque<Node> ready = new ArrayDeque<>();
        for (Node node : nodes) {
            if (inDegree.get(node.id()) == 0) {
                ready.add(node);
            }
        }
        Map<String, Node> nodesById = new LinkedHashMap<>();
        for (Node node : nodes) {
            nodesById.put(node.id(), node);
        }
        List<Node> order = new ArrayList<>();
        while (!ready.isEmpty()) {
            Node node = ready.poll();
            order.add(node);
            for (String successorId : successors.get(node.id())) {
                if (inDegree.merge(successorId, -1, Integer::sum) == 0) {
                    ready.add(nodesById.get(successorId));
                }
            }
        }
        return order;
    }

    public static final class Builder {
        private final List<Node> nodes = new ArrayList<>();
        private final List<Edge> edges = new ArrayList<>();
        private Integer maxParallelism;

        private Builder() {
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
            if (maxParallelism != null && maxParallelism < 1) {
                throw new DagValidationException(
                        "maxParallelism must be at least 1, was " + maxParallelism);
            }
            if (nodes.isEmpty()) {
                throw new DagValidationException("Dag must contain at least one node");
            }
            Map<String, Node> nodesById = new LinkedHashMap<>();
            Map<String, Method> executeMethods = new LinkedHashMap<>();
            for (Node node : nodes) {
                if (node == null) {
                    throw new DagValidationException("Node must not be null");
                }
                String id = node.id();
                if (id == null || id.isBlank()) {
                    throw new DagValidationException("Node ID must not be null or blank");
                }
                if (nodesById.containsKey(id)) {
                    throw new DagValidationException("Duplicate node ID: '" + id + "'");
                }
                if (node.operator() == null) {
                    throw new DagValidationException(
                            "Node '" + id + "' must be bound to a non-null Operator");
                }
                Method method = findSingleExecuteMethod(node);
                nodesById.put(id, node);
                executeMethods.put(id, method);
            }

            Set<Node> nodeSet = Collections.newSetFromMap(new IdentityHashMap<>());
            nodeSet.addAll(nodes);
            for (Edge edge : edges) {
                if (edge == null) {
                    throw new DagValidationException("Edge must not be null");
                }
                Node from = edge.from();
                Node to = edge.to();
                if (from == null || to == null) {
                    throw new DagValidationException("Edge must connect two nodes");
                }
                if (!nodeSet.contains(from) || !nodeSet.contains(to)) {
                    throw new DagValidationException("Edge '" + from.id() + "' -> '" + to.id()
                            + "' references a node that is not part of this Dag");
                }
                if (from.id().equals(to.id())) {
                    throw new DagValidationException("Self-loop on node '" + from.id() + "'");
                }
            }

            List<Node> order = topologicalOrder(nodes, edges);
            if (order.size() < nodes.size()) {
                Set<Node> ordered = Collections.newSetFromMap(new IdentityHashMap<>());
                ordered.addAll(order);
                List<String> cyclic = new ArrayList<>();
                for (Node node : nodes) {
                    if (!ordered.contains(node)) {
                        cyclic.add("'" + node.id() + "'");
                    }
                }
                throw new DagValidationException(
                        "Cycle detected in Dag involving node(s): " + String.join(", ", cyclic));
            }
            return new Dag(nodes, edges, executeMethods, order, maxParallelism);
        }
    }
}
