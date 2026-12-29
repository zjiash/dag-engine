package dag;

import java.lang.reflect.Array;
import java.lang.reflect.GenericArrayType;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.lang.reflect.TypeVariable;
import java.lang.reflect.WildcardType;

/**
 * Package-private type compatibility rules used by loading-time validation of edges and
 * {@link OpFallback} signatures.
 */
final class TypeMatcher {

    private TypeMatcher() {
    }

    /**
     * Whether an {@link OpExecute} output type may be passed to a successor parameter: raw types
     * allow subtypes, while generic arguments must match exactly.
     */
    static boolean isOutputAssignableToParameter(Type outputType, Type parameterType) {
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

    /**
     * Whether two generic type signatures are identical, including generic arguments.
     */
    static boolean hasSameTypeArgument(Type left, Type right) {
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
}
