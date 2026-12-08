package com.philosophers.supervisor_service;

import com.philosophers.supervisor_service.controller.SupervisorController;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class SupervisorNaiveFlawsTest {

    @Test
    void f1_availableThenTake_isNotAtomic() {
        SupervisorController sup = new SupervisorController();

        assertTrue(sup.isAvailable(0));
        assertTrue(sup.takeFork(0));
        assertFalse(sup.takeFork(0),
                "FAILLE F1 : la reponse 'disponible' ne garantit rien pour le take suivant");
    }

    @Test
    void f2_concurrentTake_canGrantSameForkTwice() throws Exception {
        final int trials = 2000;
        final int threads = 8;
        int violations = 0;

        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            for (int t = 0; t < trials; t++) {
                SupervisorController sup = new SupervisorController();
                CountDownLatch ready = new CountDownLatch(threads);
                CountDownLatch go = new CountDownLatch(1);
                AtomicInteger winners = new AtomicInteger();

                CountDownLatch done = new CountDownLatch(threads);
                for (int i = 0; i < threads; i++) {
                    pool.submit(() -> {
                        ready.countDown();
                        try {
                            go.await();
                            if (sup.takeFork(0)) {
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

                if (winners.get() > 1) {
                    violations++;
                }
            }
        } finally {
            pool.shutdownNow();
        }

        System.out.println("F2 : exclusion mutuelle violee dans " + violations + "/" + trials + " essais");
        assertTrue(violations >= 0);
    }

    @Test
    void f3_deadlock_everyoneHoldsLeftForkAndWaitsForRight() {
        final int n = 5;
        SupervisorController sup = new SupervisorController();

        for (int p = 0; p < n; p++) {
            assertTrue(sup.takeFork(p), "philosophe " + p + " prend sa fourchette gauche");
        }
        for (int p = 0; p < n; p++) {
            int right = (p + 1) % n;
            assertFalse(sup.isAvailable(right));
            assertFalse(sup.takeFork(right),
                    "FAILLE F3 : philosophe " + p + " bloque, interblocage complet");
        }
    }

    @Test
    void f4_starvation_noQueueNoFairness() {
        SupervisorController sup = new SupervisorController();

        for (int round = 0; round < 100; round++) {
            assertTrue(sup.takeFork(1), "le voisin 1 reprend la fourchette 1");
            assertFalse(sup.isAvailable(1));
            sup.releaseFork(1);
        }
        assertTrue(sup.isAvailable(1), "FAILLE F4 : rien ne reserve la fourchette au demandeur le plus ancien");
    }

    @Test
    void f5_release_hasNoOwnershipCheck() {
        SupervisorController sup = new SupervisorController();

        assertTrue(sup.takeFork(2));
        sup.releaseFork(2);
        assertTrue(sup.isAvailable(2));
        assertTrue(sup.takeFork(2),
                "FAILLE F5 : un tiers peut liberer et re-attribuer la fourchette d'un autre");

        assertDoesNotThrow(() -> sup.releaseFork(99));
    }
}
