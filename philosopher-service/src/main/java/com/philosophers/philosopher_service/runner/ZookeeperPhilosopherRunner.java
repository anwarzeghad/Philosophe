package com.philosophers.philosopher_service.runner;

import com.philosophers.philosopher_service.dto.EventDto;
import com.philosophers.philosopher_service.events.EventPublisher;
import com.philosophers.philosopher_service.protocol.ForkProtocol;
import com.philosophers.philosopher_service.protocol.ZookeeperForkLock;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.time.LocalTime;
import java.util.Random;

@Component
@ConditionalOnProperty(name = "philosopher.mode", havingValue = "zookeeper")
public class ZookeeperPhilosopherRunner implements CommandLineRunner {

    private final ZookeeperForkLock forkLock;
    private final EventPublisher events;
    private final ForkProtocol clock;
    private final Random random = new Random();

    @Value("${philosopher.id:0}")
    private int philosopherId;

    @Value("${philosopher.mode:distributed}")
    private String mode;

    public ZookeeperPhilosopherRunner(
            ZookeeperForkLock forkLock, EventPublisher events, ForkProtocol clock) {
        this.forkLock = forkLock;
        this.events = events;
        this.clock = clock;
    }

    @Override
    public void run(String... args) {
        Thread loop = new Thread(() -> {
            try {
                loop();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (Exception e) {
                e.printStackTrace();
            }
        }, "philosopher-loop");
        loop.setDaemon(true);
        loop.start();
    }

    private void loop() throws Exception {
        Thread.sleep(3000);
        while (!Thread.currentThread().isInterrupted()) {
            logState("réfléchit");
            Thread.sleep(random.nextInt(2000) + 1000);

            logState("attend (a faim)");
            sendEvent("HUNGRY");
            if (!forkLock.acquire()) {
                logState("réessaie (verrous indisponibles)");
                continue;
            }

            try {
                logState("mange");
                sendEvent("EATING");
                Thread.sleep(random.nextInt(2000) + 1000);
                sendEvent("DONE");
                logState("a fini de manger");
            } finally {
                forkLock.release();
            }
        }
    }

    private void logState(String state) {
        System.out.println(LocalTime.now() + " Philosophe " + philosopherId + " : " + state);
    }

    private void sendEvent(String state) {
        EventDto event = new EventDto(philosopherId, state, clock.nextClock(), mode);
        events.publish(event);
    }
}
