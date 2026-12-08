package com.DistributedLock.benchmark;

import com.DistributedLock.deadlock.DeadlockDetector;
import com.DistributedLock.deadlock.LockDependencyGraph;
import com.DistributedLock.service.LockManager;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Performance & Stress Testing Suite for Distributed Lock.
 *
 * All latency measurements are formatted in milliseconds (ms).
 *
 * Run using:
 * .\mvnw test -Dtest=DistributedLockPerformanceTest
 */
@SpringBootTest
public class DistributedLockPerformanceTest {

    @Autowired
    private LockManager lockManager;

    @Autowired
    private StringRedisTemplate redisTemplate;

    // =========================================================================
    // TEST 1: Fast-Path Uncontested Lock Speed (1,000 Iterations)
    // =========================================================================
    @Test
    @DisplayName("Test 1: Fast-Path Direct Acquire & Release Latency (1,000 iterations)")
    void test1_FastPathLatency() {
        int iterations = 1000;
        List<Long> latenciesNanos = new ArrayList<>(iterations);

        for (int i = 0; i < iterations; i++) {
            String lock = "perf-fast-" + i;
            String client = "client-" + i;

            long start = System.nanoTime();
            boolean acquired = lockManager.acquireDirect(lock, client);
            long end = System.nanoTime();

            assertTrue(acquired, "Fast-path acquire must succeed");
            latenciesNanos.add(end - start);

            // Clean up
            lockManager.release(lock, client);
        }

        Collections.sort(latenciesNanos);

        double minMs = latenciesNanos.get(0) / 1_000_000.0;
        double p50Ms = latenciesNanos.get((int) (iterations * 0.50)) / 1_000_000.0;
        double p90Ms = latenciesNanos.get((int) (iterations * 0.90)) / 1_000_000.0;
        double p99Ms = latenciesNanos.get((int) (iterations * 0.99)) / 1_000_000.0;
        double avgMs = latenciesNanos.stream().mapToLong(Long::longValue).average().orElse(0) / 1_000_000.0;

        System.out.println("\n================================================================================");
        System.out.println("  TEST 1: FAST-PATH UNCONTESTED ACQUISITION (1,000 iterations)");
        System.out.println("================================================================================");
        System.out.printf("  Total Iterations : %,d ops%n", iterations);
        System.out.printf("  Min Latency      : %.3f ms%n", minMs);
        System.out.printf("  P50 (Median)     : %.3f ms%n", p50Ms);
        System.out.printf("  P90 Latency      : %.3f ms%n", p90Ms);
        System.out.printf("  P99 Latency      : %.3f ms%n", p99Ms);
        System.out.printf("  Average Latency  : %.3f ms%n", avgMs);
        System.out.println("================================================================================\n");

        assertTrue(p99Ms < 25.0, "P99 latency must be under 25ms");
    }

    // =========================================================================
    // TEST 2: Deadlock Graph Cycle Detection Speed (2,000 Checks)
    // =========================================================================
    @Test
    @DisplayName("Test 2: Deadlock Detection BFS Reachability Speed (2,000 iterations)")
    void test2_DeadlockDetectionSpeed() {
        int iterations = 2000;
        List<Long> latenciesNanos = new ArrayList<>(iterations);

        // Setup a 3-node cycle in graph: client-A -> client-B -> client-C
        LockDependencyGraph graph = new LockDependencyGraph();
        DeadlockDetector detector = new DeadlockDetector(graph);

        graph.recordAcquired("lock-A", "client-A");
        graph.recordAcquired("lock-B", "client-B");
        graph.recordAcquired("lock-C", "client-C");

        graph.recordWaiting("client-A", "client-B");
        graph.recordWaiting("client-B", "client-C");

        for (int i = 0; i < iterations; i++) {
            long start = System.nanoTime();
            // client-C waiting on client-A forms the cycle: A -> B -> C -> A
            boolean deadlock = detector.willCauseDeadlock("client-C", "client-A");
            long end = System.nanoTime();

            assertTrue(deadlock, "Deadlock must be detected");
            latenciesNanos.add(end - start);
        }

        Collections.sort(latenciesNanos);

        // All times converted to milliseconds (ms)
        double minMs = latenciesNanos.get(0) / 1_000_000.0;
        double p50Ms = latenciesNanos.get((int) (iterations * 0.50)) / 1_000_000.0;
        double p90Ms = latenciesNanos.get((int) (iterations * 0.90)) / 1_000_000.0;
        double p99Ms = latenciesNanos.get((int) (iterations * 0.99)) / 1_000_000.0;
        double avgMs = latenciesNanos.stream().mapToLong(Long::longValue).average().orElse(0) / 1_000_000.0;

        System.out.println("\n================================================================================");
        System.out.println("  TEST 2: DEADLOCK BFS REACHABILITY SPEED (2,000 iterations)");
        System.out.println("================================================================================");
        System.out.printf("  Total Iterations : %,d checks%n", iterations);
        System.out.printf("  Min Latency      : %.3f ms%n", minMs);
        System.out.printf("  P50 (Median)     : %.3f ms%n", p50Ms);
        System.out.printf("  P90 Latency      : %.3f ms%n", p90Ms);
        System.out.printf("  P99 Latency      : %.3f ms%n", p99Ms);
        System.out.printf("  Average Latency  : %.3f ms%n", avgMs);
        System.out.println("================================================================================\n");

        assertTrue(avgMs < 1.0, "Average deadlock check must be under 1.0 ms");
    }

    // =========================================================================
    // TEST 3: High-Contention Concurrency Stress (50 Threads Fighting for 1 Lock)
    // =========================================================================
    @Test
    @DisplayName("Test 3: High Contention Stress (50 Threads Competing for 1 Lock)")
    void test3_HighContentionStress() throws InterruptedException {
        int totalWorkers = 50;
        String contestedLock = "stress-lock-" + UUID.randomUUID().toString().substring(0, 8);

        ExecutorService executor = Executors.newFixedThreadPool(totalWorkers);
        CountDownLatch startGate = new CountDownLatch(1);            // Starting gun
        CountDownLatch finishGate = new CountDownLatch(totalWorkers); // Wait for all 50 to finish

        AtomicInteger successfullyProcessed = new AtomicInteger(0);
        AtomicInteger mutualExclusionViolations = new AtomicInteger(0);
        AtomicInteger activeHolders = new AtomicInteger(0);

        long stressStartNanos = System.nanoTime();

        for (int i = 0; i < totalWorkers; i++) {
            final String clientId = "worker-" + i;

            executor.submit(() -> {
                try {
                    // 1. Wait at the starting line until all 50 threads are ready
                    startGate.await();

                    // 2. RETRY LOOP: Keep trying until this worker gets the lock
                    while (!lockManager.acquireDirect(contestedLock, clientId)) {
                        Thread.sleep(10); // Wait 10ms and try again
                    }

                    // 3. SAFETY CHECK: Verify only ONE thread is inside right now
                    int currentHolders = activeHolders.incrementAndGet();
                    if (currentHolders > 1) {
                        mutualExclusionViolations.incrementAndGet(); // BUG: Two threads got the lock together!
                    }

                    // 4. Simulate real business work (e.g. updating a bank balance)
                    Thread.sleep(5);

                    // 5. Exit critical section and release lock in Redis
                    activeHolders.decrementAndGet();
                    successfullyProcessed.incrementAndGet();
                    lockManager.release(contestedLock, clientId);

                } catch (Exception e) {
                    e.printStackTrace();
                } finally {
                    finishGate.countDown(); // Tell main test: "I am done"
                }
            });
        }

        // FIRE! Release all 50 threads at the exact same instant
        startGate.countDown();

        // Wait up to 20 seconds for all 50 workers to finish
        boolean finishedInTime = finishGate.await(20, TimeUnit.SECONDS);
        long stressDurationMs = (System.nanoTime() - stressStartNanos) / 1_000_000;
        executor.shutdown();

        System.out.println("\n================================================================================");
        System.out.println("  TEST 3: HIGH-CONTENTION CONCURRENCY STRESS REPORT (50 THREADS)");
        System.out.println("================================================================================");
        System.out.printf("  Concurrent Workers       : %d threads%n", totalWorkers);
        System.out.printf("  Mutual Exclusion Bugs    : %d (0 = 100%% Safe)%n", mutualExclusionViolations.get());
        System.out.printf("  Total Processed Locks    : %d / %d%n", successfullyProcessed.get(), totalWorkers);
        System.out.printf("  Total Time Taken         : %d ms%n", stressDurationMs);
        System.out.println("================================================================================\n");

        // Assertions: 100% Safety and 100% Completion
        assertTrue(finishedInTime, "All 50 workers must finish within 20 seconds");
        assertEquals(50, successfullyProcessed.get(), "All 50 workers must successfully complete");
        assertEquals(0, mutualExclusionViolations.get(), "Mutual exclusion must NEVER be violated!");

        // Clean up Redis
        redisTemplate.delete("lock:" + contestedLock);
    }
}
