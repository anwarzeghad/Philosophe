package com.philosophers.supervisor_service.controller;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.web.bind.annotation.*;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@RestController
@RequestMapping("/forks")
public class SupervisorController {
    private final Map<Integer, Boolean> forks = new ConcurrentHashMap<>();
    private final long unsafeDelayMs;

    public SupervisorController() {
        this(0);
    }

    @Autowired
    public SupervisorController(@Value("${supervisor.unsafe-delay-ms:0}") long unsafeDelayMs) {
        this.unsafeDelayMs = unsafeDelayMs;
    }

    @GetMapping("/{forkId}/available")
    public boolean isAvailable(@PathVariable int forkId) {
        return !forks.getOrDefault(forkId, false);
    }

    @PostMapping("/{forkId}/take")
    public boolean takeFork(@PathVariable int forkId) {
        Boolean isTaken = forks.getOrDefault(forkId, false);
        if (!isTaken) {
            forks.put(forkId, true);
            System.out.println("Fourchette " + forkId + " attribuée.");
            return true;
        }
        System.out.println("Fourchette " + forkId + " occupée.");
        return false;
    }

    // partie 3.1 : meme demande que /take mais sans verrou, deux threads peuvent passer le test en meme temps
    @PostMapping("/take-unsafe")
    public boolean takeBothForksUnsafe(@RequestParam int left, @RequestParam int right) throws InterruptedException {
        boolean leftFree = !forks.getOrDefault(left, false);
        boolean rightFree = !forks.getOrDefault(right, false);
        if (leftFree && rightFree) {
            if (unsafeDelayMs > 0) {
                Thread.sleep(unsafeDelayMs);
            }
            forks.put(left, true);
            forks.put(right, true);
            System.out.println("Fourchettes " + left + " et " + right + " attribuées (sans verrou).");
            return true;
        }
        System.out.println("Fourchettes " + left + " et " + right + " refusées.");
        return false;
    }

    // partie 3.2 : verification + reservation des deux fourchettes de facon atomique
    private final Object lock = new Object();

    @PostMapping("/take")
    public boolean takeBothForks(@RequestParam int left, @RequestParam int right) {
        synchronized (lock) {
            boolean leftFree = !forks.getOrDefault(left, false);
            boolean rightFree = !forks.getOrDefault(right, false);
            if (leftFree && rightFree) {
                forks.put(left, true);
                forks.put(right, true);
                System.out.println("Fourchettes " + left + " et " + right + " attribuées.");
                return true;
            }
            System.out.println("Fourchettes " + left + " et " + right + " refusées.");
            return false;
        }
    }

    @PostMapping("/{forkId}/release")
    public void releaseFork(@PathVariable int forkId) {
        synchronized (lock) {
            forks.put(forkId, false);
            System.out.println("Fourchette " + forkId + " libérée.");
        }
    }
}
