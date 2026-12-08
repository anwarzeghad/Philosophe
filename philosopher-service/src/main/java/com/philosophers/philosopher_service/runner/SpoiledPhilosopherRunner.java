package com.philosophers.philosopher_service.runner;

import com.philosophers.philosopher_service.dto.EventDto;
import com.philosophers.philosopher_service.events.EventPublisher;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.time.LocalTime;
import java.util.Random;

// partie 1 : aucune fourchette partagee, chacun mange quand il a faim
@Component
@ConditionalOnProperty(name = "philosopher.mode", havingValue = "spoiled")
public class SpoiledPhilosopherRunner implements CommandLineRunner {

    private final EventPublisher events;
    private final Random random = new Random();

    private long logicalClock = 0;

    @Value("${philosopher.id:0}")
    private int philosopherId;

    @Value("${philosopher.mode:distributed}")
    private String mode;

    public SpoiledPhilosopherRunner(EventPublisher events) {
        this.events = events;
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

        while (true) {
            logState("réfléchit");
            Thread.sleep(random.nextInt(2000) + 1000);

            logState("a faim");
            sendEvent("HUNGRY");

            logState("mange");
            sendEvent("EATING");
            Thread.sleep(random.nextInt(2000) + 1000);
            sendEvent("DONE");
            logState("a fini de manger");
        }
    }

    private void logState(String state) {
        System.out.println(LocalTime.now() + " Philosophe " + philosopherId + " : " + state);
    }

    private void sendEvent(String state) {
        logicalClock++;
        events.publish(new EventDto(philosopherId, state, logicalClock, mode));
    }
}
