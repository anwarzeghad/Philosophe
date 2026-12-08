package com.philosophers.philosopher_service.runner;

import com.philosophers.philosopher_service.dto.EventDto;
import com.philosophers.philosopher_service.events.EventPublisher;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.boot.CommandLineRunner;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestTemplate;

import java.util.Random;

@Component
// unsafe : partie 3.1 (superviseur sans verrou), supervisor : partie 3.2
@ConditionalOnExpression("'${philosopher.mode:distributed}' == 'supervisor' or '${philosopher.mode:distributed}' == 'unsafe'")
public class PhilosopherRunner implements CommandLineRunner {

    private final RestTemplate restTemplate;
    private final EventPublisher events;
    private final Random random = new Random();

    private long logicalClock = 0;

    @Value("${philosopher.id:0}")
    private int philosopherId;

    @Value("${philosopher.mode:distributed}")
    private String mode;

    @Value("${philosophers.total:5}")
    private int totalPhilosophers;

    @Value("${supervisor.url:http://localhost:8082}")
    private String supervisorUrl;

    public PhilosopherRunner(RestTemplate restTemplate, EventPublisher events) {
        this.restTemplate = restTemplate;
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

        int leftFork = philosopherId;
        int rightFork = (philosopherId + 1) % totalPhilosophers;

        while (true) {
            logState("réfléchit");
            Thread.sleep(random.nextInt(2000) + 1000);

            logState("attend (a faim)");
            sendEvent("HUNGRY");

            if (requestBothForks(leftFork, rightFork)) {
                logState("mange");
                sendEvent("EATING");
                Thread.sleep(random.nextInt(2000) + 1000);
                sendEvent("DONE");
                logState("a fini de manger");

                releaseFork(rightFork);
                releaseFork(leftFork);
            } else {
                Thread.sleep(random.nextInt(500) + 200);
            }
        }
    }

    private boolean requestBothForks(int leftFork, int rightFork) {
        try {
            return Boolean.TRUE.equals(
                restTemplate.postForObject(
                    supervisorUrl + ("unsafe".equals(mode) ? "/forks/take-unsafe" : "/forks/take") + "?left=" + leftFork + "&right=" + rightFork,
                    null,
                    Boolean.class)
            );
        } catch (Exception e) {
            return false;
        }
    }

    private void logState(String state) {
        System.out.println("Philosophe " + philosopherId + " : " + state);
    }

    private void releaseFork(int forkId) {
        try {
            restTemplate.postForObject(
                supervisorUrl + "/forks/" + forkId + "/release",
                null,
                Void.class);
        } catch (Exception e) {
            System.err.println("Erreur libération fourchette : " + e.getMessage());
        }
    }

    private void sendEvent(String state) {
        logicalClock++;
        EventDto event = new EventDto(philosopherId, state, logicalClock, mode);

        events.publish(event);
    }
}
