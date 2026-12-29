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
    private final Runnable cancelAction;

    ExecutionHandle(Runnable cancelAction) {
        this.cancelAction = cancelAction;
    }

    public Status status() {
        return status.get();
    }

    /**
     * Cancels this execution: unfinished nodes are cancelled, running node threads are
     * interrupted, and the execution completes immediately as CANCELLED. Has no effect once the
     * execution has reached a terminal status.
     */
    public void cancel() {
        cancelAction.run();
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
