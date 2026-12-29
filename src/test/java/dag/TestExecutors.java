package dag;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Shared helpers for tests that need a real, daemon-threaded executor.
 */
final class TestExecutors {

    private TestExecutors() {
    }

    static ExecutorService daemonPool(int threads) {
        return Executors.newFixedThreadPool(threads, runnable -> {
            Thread thread = new Thread(runnable);
            thread.setDaemon(true);
            return thread;
        });
    }
}
