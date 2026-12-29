package dag;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Marks the optional public fallback method of an {@link Operator}.
 *
 * <p>A fallback is invoked once with the same arguments as the {@link OpExecute} method when the
 * main execution throws. Its parameter types and return type must match {@link OpExecute} exactly.
 */
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
public @interface OpFallback {
}
