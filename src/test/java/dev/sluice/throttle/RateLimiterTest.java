package dev.sluice.throttle;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class RateLimiterTest {

    @Test
    void pacesToConfiguredRate() throws Exception {
        long[] now = {0};
        List<Long> sleeps = new ArrayList<>();
        RateLimiter rl = new RateLimiter(100, () -> now[0], (ms, ns) -> {
            sleeps.add(ms);
            now[0] += ms * 1_000_000 + ns;
        });

        rl.acquire(50);  // first call goes through immediately
        rl.acquire(50);  // must wait for the previous 50 permits = 500 ms
        rl.acquire(100); // waits for the previous 50 = 500 ms

        assertEquals(List.of(500L, 500L), sleeps);
        assertEquals(1_000_000_000L, now[0]);
    }

    @Test
    void doesNotAccumulateCreditWhileIdle() throws Exception {
        long[] now = {0};
        List<Long> sleeps = new ArrayList<>();
        RateLimiter rl = new RateLimiter(10, () -> now[0], (ms, ns) -> {
            sleeps.add(ms);
            now[0] += ms * 1_000_000 + ns;
        });
        rl.acquire(1);
        now[0] += 60_000_000_000L; // idle a minute
        rl.acquire(10);            // immediate
        rl.acquire(1);             // pays for the 10 above: 1 s
        assertEquals(List.of(1000L), sleeps);
    }
}
