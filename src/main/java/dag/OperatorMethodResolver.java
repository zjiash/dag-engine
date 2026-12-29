package dag;

import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.Type;
import java.util.Arrays;

/**
 * Package-private resolution and annotation/signature validation of an operator's
 * {@link OpExecute} and {@link OpFallback} methods.
 */
final class OperatorMethodResolver {

    private OperatorMethodResolver() {
    }

    static Method executeMethod(Node node) {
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

    static Method fallbackMethod(Node node, Method executeMethod) {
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
                if (!TypeMatcher.hasSameTypeArgument(executeParameters[i], fallbackParameters[i])) {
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
        if (!TypeMatcher.hasSameTypeArgument(executeReturnType, fallbackReturnType)) {
            throw new DagValidationException("Node '" + node.id() + "': @OpFallback method '"
                    + fallback.getName() + "' return type '" + fallbackReturnType.getTypeName()
                    + "' must exactly match @OpExecute method '" + executeMethod.getName()
                    + "' return type '" + executeReturnType.getTypeName() + "'");
        }
        fallback.trySetAccessible();
        return fallback;
    }
}
