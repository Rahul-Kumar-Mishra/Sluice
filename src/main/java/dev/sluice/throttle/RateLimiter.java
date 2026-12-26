package dev.sluice.throttle;

/**
 * Paces writes to at most {@code permitsPerSecond}. {@code acquire(n)} blocks until n permits are available.
 * After an idle period one call may go through immediately; the following calls pay for it.
 */
public final class RateLimiter {

    private final long nanosPerPermit;
    private final Sleeper sleeper;
    private final Clock clock;
    private long nextFreeNanos;

    public RateLimiter(double permitsPerSecond) {
        this(permitsPerSecond, System::nanoTime, Thread::sleep);
    }

    RateLimiter(double permitsPerSecond, Clock clock, Sleeper sleeper) {
        if (permitsPerSecond <= 0) throw new IllegalArgumentException("permitsPerSecond must be > 0");
        this.nanosPerPermit = Math.max(1, (long) (1_000_000_000L / permitsPerSecond));
        this.clock = clock;
        this.sleeper = sleeper;
        this.nextFreeNanos = clock.nanoTime();
    }

    public synchronized void acquire(int permits) throws InterruptedException {
        long now = clock.nanoTime();
        long waitNanos = Math.max(0, nextFreeNanos - now);
        nextFreeNanos = Math.max(nextFreeNanos, now) + permits * nanosPerPermit;
        if (waitNanos > 0) sleeper.sleep(waitNanos / 1_000_000, (int) (waitNanos % 1_000_000));
    }

    @FunctionalInterface
    interface Clock {
        long nanoTime();
    }

    @FunctionalInterface
    interface Sleeper {
        void sleep(long millis, int nanos) throws InterruptedException;
    }
}
