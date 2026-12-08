package com.philosophers.philosopher_service.runner;

import com.philosophers.philosopher_service.dto.EventDto;
import com.philosophers.philosopher_service.events.EventPublisher;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestTemplate;

import java.time.LocalTime;
import java.util.Random;

// partie 2 : on demande au superviseur si la fourchette est libre, puis on la prend, une fourchette a la fois
@Component
@ConditionalOnProperty(name = "philosopher.mode", havingValue = "naive")
public class NaivePhilosopherRunner implements CommandLineRunner {

    private final RestTemplate restTemplate;
    private final EventPublisher events;
    private final Random random = new Random();

    private long logicalClock = 0;

    @Value("${philosopher.id:0}")
    private int philosopherId;

    @Value("${philosophers.total:5}")
    private int totalPhilosophers;

    @Value("${philosopher.mode:distributed}")
    private String mode;

    @Value("${supervisor.url:http://localhost:8082}")
    private String supervisorUrl;

    public NaivePhilosopherRunner(RestTemplate restTemplate, EventPublisher events) {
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

            if (requestFork(leftFork)) {
                if (requestFork(rightFork)) {
                    logState("mange");
                    sendEvent("EATING");
                    Thread.sleep(random.nextInt(2000) + 1000);
                    sendEvent("DONE");
                    logState("a fini de manger");
                    releaseFork(rightFork);
                }
                releaseFork(leftFork);
            }
        }
    }

    private boolean isForkAvailable(int forkId) {
        try {
            return Boolean.TRUE.equals(restTemplate.getForObject(
                    supervisorUrl + "/forks/" + forkId + "/available", Boolean.class));
        } catch (Exception e) {
            return false;
        }
    }

    private boolean requestFork(int forkId) {
        if (!isForkAvailable(forkId)) {
            return false;
        }
        try {
            return Boolean.TRUE.equals(restTemplate.postForObject(
                    supervisorUrl + "/forks/" + forkId + "/take", null, Boolean.class));
        } catch (Exception e) {
            return false;
        }
    }

    private void releaseFork(int forkId) {
        try {
            restTemplate.postForObject(supervisorUrl + "/forks/" + forkId + "/release", null, Void.class);
        } catch (Exception e) {
            System.err.println("Erreur libération fourchette : " + e.getMessage());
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
