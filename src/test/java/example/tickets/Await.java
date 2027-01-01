package example.tickets;

import java.time.Duration;
import java.util.function.BooleanSupplier;

/** Waits for a condition instead of sleeping for a fixed time. */
public final class Await {

    private static final Duration TIMEOUT = Duration.ofSeconds(60);

    private Await() {
    }

    public static void until(String description, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + TIMEOUT.toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("Timed out waiting until " + description);
            }
            Thread.sleep(20);
        }
    }
}
