package dag;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Marks the public method of an {@link Operator} that executes a node.
 *
 * <p>The method's parameters are bound positionally to the node's incoming edges; its return value
 * is the node output.
 */
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
public @interface OpExecute {
}
