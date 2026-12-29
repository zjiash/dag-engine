package dag;

import java.lang.reflect.Array;
import java.lang.reflect.GenericArrayType;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.lang.reflect.TypeVariable;
import java.lang.reflect.WildcardType;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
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
    private final Map<String, Method> fallbackMethods;
    private final List<Node> topologicalOrder;
    private final Integer maxParallelism;

    private Dag(List<Node> nodes, List<Edge> edges, Map<String, Method> executeMethods,
                Map<String, Method> fallbackMethods, List<Node> topologicalOrder,
                Integer maxParallelism) {
        this.nodes = Collections.unmodifiableList(new ArrayList<>(nodes));
        this.edges = Collections.unmodifiableList(new ArrayList<>(edges));
        this.executeMethods = Collections.unmodifiableMap(new LinkedHashMap<>(executeMethods));
        this.fallbackMethods = Collections.unmodifiableMap(new LinkedHashMap<>(fallbackMethods));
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

    Method fallbackMethod(String nodeId) {
        return fallbackMethods.get(nodeId);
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

    private static Method findFallbackMethod(Node node, Method executeMethod) {
        Class<?> operatorClass = node.operator().getClass();
        for (Class<?> type = operatorClass; type != null && type != Object.class;
                type = type.getSuperclass()) {
            for (Method method : type.getDeclaredMethods()) {
                if (method.isAnnotationPresent(OpFallback.class)
                        && !method.isBridge() && !method.isSynthetic()
                        && !Modifier.isPublic(method.getModifiers())) {
                    throw new DagValidationException("Node '" + node.id() + "': operator "
                            + operatorClass.getName() + " declares non-public @OpFallback method '"
                            + method.getName() + "'; @OpFallback methods must be public");
                }
            }
        }
        Method fallback = null;
        for (Method method : operatorClass.getMethods()) {
            if (method.isAnnotationPresent(OpFallback.class)
                    && !method.isBridge() && !method.isSynthetic()) {
                if (fallback != null) {
                    throw new DagValidationException("Node '" + node.id() + "': operator "
                            + operatorClass.getName()
                            + " must have at most one public @OpFallback method, found multiple: "
                            + fallback.getName() + ", " + method.getName());
                }
                fallback = method;
            }
        }
        if (fallback == null) {
            return null;
        }
        Type[] executeParameters = executeMethod.getGenericParameterTypes();
        Type[] fallbackParameters = fallback.getGenericParameterTypes();
        boolean parametersMatch = executeParameters.length == fallbackParameters.length;
        if (parametersMatch) {
            for (int i = 0; i < executeParameters.length; i++) {
                if (!hasSameTypeArgument(executeParameters[i], fallbackParameters[i])) {
                    parametersMatch = false;
                    break;
                }
            }
        }
        if (!parametersMatch) {
            throw new DagValidationException("Node '" + node.id() + "': @OpFallback method '"
                    + fallback.getName() + "' parameter types "
                    + Arrays.toString(fallbackParameters)
                    + " must exactly match @OpExecute method '" + executeMethod.getName()
                    + "' parameter types " + Arrays.toString(executeParameters));
        }
        Type executeReturnType = executeMethod.getGenericReturnType();
        Type fallbackReturnType = fallback.getGenericReturnType();
        if (!hasSameTypeArgument(executeReturnType, fallbackReturnType)) {
            throw new DagValidationException("Node '" + node.id() + "': @OpFallback method '"
                    + fallback.getName() + "' return type '" + fallbackReturnType.getTypeName()
                    + "' must exactly match @OpExecute method '" + executeMethod.getName()
                    + "' return type '" + executeReturnType.getTypeName() + "'");
        }
        fallback.trySetAccessible();
        return fallback;
    }

    private static boolean isOutputAssignableToParameter(Type outputType, Type parameterType) {
        Class<?> outputRaw = rawClass(outputType);
        Class<?> parameterRaw = rawClass(parameterType);
        if (outputRaw == null || parameterRaw == null || !parameterRaw.isAssignableFrom(outputRaw)) {
            return false;
        }
        if (outputType instanceof ParameterizedType output
                && parameterType instanceof ParameterizedType parameter) {
            Type[] outputArguments = output.getActualTypeArguments();
            Type[] parameterArguments = parameter.getActualTypeArguments();
            if (outputArguments.length != parameterArguments.length) {
                return false;
            }
            for (int i = 0; i < outputArguments.length; i++) {
                if (!hasSameTypeArgument(outputArguments[i], parameterArguments[i])) {
                    return false;
                }
            }
            return true;
        }
        return !(outputType instanceof ParameterizedType)
                && !(parameterType instanceof ParameterizedType);
    }

    private static boolean hasSameTypeArgument(Type left, Type right) {
        if (left instanceof ParameterizedType leftParameterized
                && right instanceof ParameterizedType rightParameterized) {
            if (rawClass(leftParameterized) != rawClass(rightParameterized)) {
                return false;
            }
            Type[] leftArguments = leftParameterized.getActualTypeArguments();
            Type[] rightArguments = rightParameterized.getActualTypeArguments();
            if (leftArguments.length != rightArguments.length) {
                return false;
            }
            for (int i = 0; i < leftArguments.length; i++) {
                if (!hasSameTypeArgument(leftArguments[i], rightArguments[i])) {
                    return false;
                }
            }
            return true;
        }
        if (left instanceof GenericArrayType leftArray
                && right instanceof GenericArrayType rightArray) {
            return hasSameTypeArgument(leftArray.getGenericComponentType(),
                    rightArray.getGenericComponentType());
        }
        if (left instanceof Class<?> leftClass && right instanceof Class<?> rightClass) {
            return leftClass == rightClass;
        }
        return left.equals(right);
    }

    private static Class<?> rawClass(Type type) {
        if (type instanceof Class<?> clazz) {
            return clazz;
        }
        if (type instanceof ParameterizedType parameterized
                && parameterized.getRawType() instanceof Class<?> raw) {
            return raw;
        }
        if (type instanceof GenericArrayType array) {
            Class<?> component = rawClass(array.getGenericComponentType());
            return component == null ? null : Array.newInstance(component, 0).getClass();
        }
        if (type instanceof WildcardType wildcard && wildcard.getUpperBounds().length > 0) {
            return rawClass(wildcard.getUpperBounds()[0]);
        }
        if (type instanceof TypeVariable<?> variable && variable.getBounds().length > 0) {
            return rawClass(variable.getBounds()[0]);
        }
        return null;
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
                Method method = findSingleExecuteMethod(node);
                Method fallback = findFallbackMethod(node, method);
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
                    if (!isOutputAssignableToParameter(outputType, parameterType)) {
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

            return new Dag(nodes, edges, executeMethods, fallbackMethods, order, maxParallelism);
        }
    }
}
