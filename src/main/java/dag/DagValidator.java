package dag;

import java.lang.reflect.Method;
import java.lang.reflect.Type;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Package-private loading-time validation performed by {@link Dag.Builder#build()}. Stops at the
 * first violation and throws {@link DagValidationException}.
 */
final class DagValidator {

    private DagValidator() {
    }

    static Validated validate(List<Node> nodes, List<Edge> edges, Integer maxParallelism) {
        if (maxParallelism != null && maxParallelism < 1) {
            throw new DagValidationException(
                    "maxParallelism must be at least 1, was " + maxParallelism);
        }
        if (nodes.isEmpty()) {
            throw new DagValidationException("Dag must contain at least one node");
        }
        Map<String, Node> nodesById = new LinkedHashMap<>();
        Map<String, Method> executeMethods = new LinkedHashMap<>();
        Map<String, Method> fallbackMethods = new LinkedHashMap<>();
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
            Method method = OperatorMethodResolver.executeMethod(node);
            Method fallback = OperatorMethodResolver.fallbackMethod(node, method);
            nodesById.put(id, node);
            executeMethods.put(id, method);
            if (fallback != null) {
                fallbackMethods.put(id, fallback);
            }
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
        Map<String, List<Edge>> incomingByNode = new LinkedHashMap<>();
        for (Node node : nodes) {
            incomingByNode.put(node.id(), new ArrayList<>());
        }
        for (Edge edge : edges) {
            incomingByNode.get(edge.to().id()).add(edge);
        }
        for (Node node : nodes) {
            Method method = executeMethods.get(node.id());
            if (method.getReturnType() == void.class) {
                for (Edge edge : edges) {
                    if (edge.from().id().equals(node.id())) {
                        throw new DagValidationException("Node '" + node.id()
                                + "': @OpExecute method '" + method.getName()
                                + "' returns void and must not have outgoing edges (found edge '"
                                + edge.from().id() + "' -> '" + edge.to().id() + "')");
                    }
                }
            }
        }
        for (Node node : nodes) {
            Method method = executeMethods.get(node.id());
            int parameterCount = method.getParameterCount();
            int incomingCount = incomingByNode.get(node.id()).size();
            if (incomingCount != parameterCount) {
                throw new DagValidationException("Node '" + node.id() + "': @OpExecute method '"
                        + method.getName() + "' declares " + parameterCount
                        + " parameter(s) but node has " + incomingCount + " incoming edge(s)");
            }
        }
        for (Node node : nodes) {
            Method method = executeMethods.get(node.id());
            List<Edge> incoming = incomingByNode.get(node.id());
            Type[] parameterTypes = method.getGenericParameterTypes();
            for (int index = 0; index < incoming.size(); index++) {
                Edge edge = incoming.get(index);
                Method producer = executeMethods.get(edge.from().id());
                Type outputType = producer.getGenericReturnType();
                Type parameterType = parameterTypes[index];
                if (!TypeMatcher.isOutputAssignableToParameter(outputType, parameterType)) {
                    throw new DagValidationException("Edge '" + edge.from().id() + "' -> '"
                            + node.id() + "': output type '" + outputType.getTypeName()
                            + "' of node '" + edge.from().id() + "' @OpExecute method '"
                            + producer.getName() + "' is not assignable to parameter type '"
                            + parameterType.getTypeName() + "' at position " + index
                            + " of node '" + node.id() + "' @OpExecute method '"
                            + method.getName() + "'");
                }
            }
        }

        return new Validated(executeMethods, fallbackMethods);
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

    /** Validated, resolved operator methods keyed by node ID. */
    static final class Validated {
        private final Map<String, Method> executeMethods;
        private final Map<String, Method> fallbackMethods;

        private Validated(Map<String, Method> executeMethods,
                          Map<String, Method> fallbackMethods) {
            this.executeMethods = executeMethods;
            this.fallbackMethods = fallbackMethods;
        }

        Map<String, Method> executeMethods() {
            return executeMethods;
        }

        Map<String, Method> fallbackMethods() {
            return fallbackMethods;
        }
    }
}
