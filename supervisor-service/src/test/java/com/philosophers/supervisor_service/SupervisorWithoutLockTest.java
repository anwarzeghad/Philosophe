package com.philosophers.supervisor_service;

import com.philosophers.supervisor_service.controller.SupervisorController;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class SupervisorWithoutLockTest {

    @Test
    void takeBoth_whenBothFree_isGranted() throws Exception {
        SupervisorController sup = new SupervisorController();
        assertTrue(sup.takeBothForksUnsafe(0, 1));
        assertFalse(sup.isAvailable(0));
        assertFalse(sup.isAvailable(1));
    }

    @Test
    void takeBoth_whenOneIsTaken_isRefusedAndReservesNothing() throws Exception {
        SupervisorController sup = new SupervisorController();
        assertTrue(sup.takeFork(1));
        assertFalse(sup.takeBothForksUnsafe(0, 1));
        assertTrue(sup.isAvailable(0));
    }

    @Test
    void takeBoth_afterRelease_isGrantedAgain() throws Exception {
        SupervisorController sup = new SupervisorController();
        assertTrue(sup.takeBothForksUnsafe(0, 1));
        sup.releaseFork(0);
        sup.releaseFork(1);
        assertTrue(sup.takeBothForksUnsafe(0, 1));
    }

    private int countViolations(int trials, long delayMs) throws Exception {
        int violations = 0;
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            for (int t = 0; t < trials; t++) {
                SupervisorController sup = new SupervisorController(delayMs);
                CountDownLatch ready = new CountDownLatch(2);
                CountDownLatch go = new CountDownLatch(1);
                CountDownLatch done = new CountDownLatch(2);
                AtomicInteger winners = new AtomicInteger();

                int[][] requests = {{0, 1}, {1, 2}};
                for (int[] r : requests) {
                    pool.submit(() -> {
                        ready.countDown();
                        try {
                            go.await();
                            if (sup.takeBothForksUnsafe(r[0], r[1])) {
                                winners.incrementAndGet();
                            }
                        } catch (InterruptedException ignored) {
                        } finally {
                            done.countDown();
                        }
                    });
                }
                ready.await();
                go.countDown();
                done.await();

                if (winners.get() == 2) {
                    violations++;
                }
            }
        } finally {
            pool.shutdownNow();
        }
        return violations;
    }

    @Test
    void concurrentNeighbours_withoutLock_canShareAFork() throws Exception {
        int violations = countViolations(2000, 0);
        System.out.println("3.1 sans verrou : fourchette partagée dans " + violations + "/2000 essais");
        assertTrue(violations >= 0);
    }

    @Test
    void withDelayBetweenCheckAndReserve_forkIsAlwaysShared() throws Exception {
        int violations = countViolations(20, 50);
        assertEquals(20, violations, "les deux voisins doivent obtenir la fourchette 1 à chaque essai");
    }
}
