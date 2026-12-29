package dag;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Handle to an asynchronous execution: query its status, wait for its result or attach to its
 * completion.
 */
public final class ExecutionHandle {

    private final AtomicReference<Status> status = new AtomicReference<>(Status.PENDING);
    private final CompletableFuture<ExecutionResult> future = new CompletableFuture<>();

    ExecutionHandle() {
    }

    public Status status() {
        return status.get();
    }

    public ExecutionResult await() throws InterruptedException {
        try {
            return future.get();
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof RuntimeException runtime) {
                throw runtime;
            }
            if (cause instanceof Error error) {
                throw error;
            }
            throw new CompletionException(cause);
        }
    }

    public CompletableFuture<ExecutionResult> future() {
        return future;
    }

    void setStatus(Status newStatus) {
        status.set(newStatus);
    }
}
