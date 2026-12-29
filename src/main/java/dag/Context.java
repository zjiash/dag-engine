package dag;

/**
 * Marker interface for caller-supplied execution context.
 *
 * <p>An implementation is passed to {@link DagEngine#execute(Dag, Context)} and is shared by every
 * node (including fallbacks) of that execution. The engine passes the instance through untouched
 * and does not synchronize access to it; concurrent safety is the caller's responsibility.
 *
 * <p>Operator methods read the current execution's context through {@link Contexts#current()} or
 * {@link Contexts#current(Class)}.
 */
public interface Context {
}
