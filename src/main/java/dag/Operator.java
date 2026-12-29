package dag;

/**
 * Marker interface for user-defined node logic.
 *
 * <p>An implementation provides its entry point by annotating exactly one public method with
 * {@link OpExecute}. The method's parameters are the node inputs and its return value is the node
 * output.
 */
public interface Operator {
}
