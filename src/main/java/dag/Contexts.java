package dag;

import com.alibaba.ttl.TransmittableThreadLocal;

import java.util.Objects;

/**
 * Static entry point for reading the {@link Context} of the execution running on the current
 * thread.
 *
 * <p>The context is only visible while an operator method ({@link OpExecute} or
 * {@link OpFallback}) is executing on a worker thread and to code it calls synchronously.
 */
public final class Contexts {

    // Newly created threads must not inherit a context implicitly: the engine installs it
    // explicitly around operator invocations. TTL's default copier is kept intact so user code
    // wrapping its own executors with TTL can still transmit the context.
    private static final TransmittableThreadLocal<Context> CURRENT = new TransmittableThreadLocal<>() {
        @Override
        protected Context childValue(Context parentValue) {
            return null;
        }
    };

    private Contexts() {
    }

    /**
     * Returns the current execution's context, or {@code null} when the current thread is not
     * executing an operator method or the execution was started without a context.
     */
    public static Context current() {
        return CURRENT.get();
    }

    /**
     * Returns the current execution's context cast to the given type.
     *
     * @throws IllegalStateException when no context is visible on the current thread or the
     *         visible context is not an instance of {@code type}
     */
    public static <T> T current(Class<T> type) {
        Objects.requireNonNull(type, "type must not be null");
        Context context = CURRENT.get();
        if (context == null) {
            throw new IllegalStateException("No Context is available on the current thread");
        }
        if (!type.isInstance(context)) {
            throw new IllegalStateException("Current Context is " + context.getClass().getName()
                    + ", not " + type.getName());
        }
        return type.cast(context);
    }

    /**
     * Installs {@code context} as the current thread's context and returns the previously
     * installed value.
     */
    static Context swap(Context context) {
        Context previous = CURRENT.get();
        CURRENT.set(context);
        return previous;
    }

    /**
     * Restores the value returned by {@link #swap(Context)}.
     */
    static void restore(Context previous) {
        if (previous == null) {
            CURRENT.remove();
        } else {
            CURRENT.set(previous);
        }
    }
}
