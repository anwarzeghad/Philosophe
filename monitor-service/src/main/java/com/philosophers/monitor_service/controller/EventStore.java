package com.philosophers.monitor_service.controller;

import com.philosophers.monitor_service.dto.EventDto;
import com.philosophers.monitor_service.dto.MetricsDto;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Component;

import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

@Component
public class EventStore {

    // un philosophe redemarre (startedAt plus grand) passe devant ses anciens evenements
    static final Comparator<EventDto> ORDER = Comparator.comparingLong(EventDto::startedAt)
            .thenComparingLong(EventDto::logicalClock);

    private final List<EventDto> events = new CopyOnWriteArrayList<>();
    private final Map<Long, EventDto> lastEvents = new ConcurrentHashMap<>();
    private final MeterRegistry metrics;

    public EventStore(MeterRegistry metrics) {
        this.metrics = metrics;
    }

    public void record(EventDto event) {
        events.add(event);
        lastEvents.merge(event.philosopherId(), event,
                (old, neu) -> ORDER.compare(neu, old) >= 0 ? neu : old);
        metrics.counter("philosophers.events", "state", String.valueOf(event.state())).increment();
        System.out.println("LOG MONITEUR -> Philosophe " + event.philosopherId()
                + " | État : " + event.state()
                + " | Horloge : " + event.logicalClock());
    }

    // mode du philosophe demarre le plus recemment : les evenements d'un mode precedent sont ignores
    String currentMode() {
        return lastEvents.values().stream()
                .max(Comparator.comparingLong(EventDto::startedAt))
                .map(EventDto::mode)
                .orElse(null);
    }

    public Map<Long, List<EventDto>> history() {
        return group(events);
    }

    private static Map<Long, List<EventDto>> group(List<EventDto> list) {
        Map<Long, List<EventDto>> result = new TreeMap<>();
        list.stream()
                .sorted(ORDER)
                .forEach(e -> result.computeIfAbsent(e.philosopherId(), k -> new java.util.ArrayList<>()).add(e));
        return result;
    }

    // attente = temps entre le premier "a faim" et le repas qui suit (meme demarrage du philosophe)
    public MetricsDto metrics() {
        String mode = currentMode();
        List<EventDto> sameMode = events.stream().filter(e -> Objects.equals(e.mode(), mode)).toList();
        Map<Long, Integer> meals = new TreeMap<>();
        int totalMeals = 0;
        long waitSum = 0;
        long waitMax = 0;
        int waits = 0;
        for (Map.Entry<Long, List<EventDto>> entry : group(sameMode).entrySet()) {
            meals.put(entry.getKey(), 0);
            EventDto hungry = null;
            for (EventDto e : entry.getValue()) {
                if ("HUNGRY".equals(e.state())) {
                    if (hungry == null) {
                        hungry = e;
                    }
                } else if ("EATING".equals(e.state())) {
                    if (hungry != null && hungry.startedAt().equals(e.startedAt())
                            && hungry.timestamp() > 0 && e.timestamp() >= hungry.timestamp()) {
                        long wait = e.timestamp() - hungry.timestamp();
                        waitSum += wait;
                        waitMax = Math.max(waitMax, wait);
                        waits++;
                    }
                    hungry = null;
                } else if ("DONE".equals(e.state())) {
                    meals.merge(entry.getKey(), 1, Integer::sum);
                    totalMeals++;
                    hungry = null;
                }
            }
        }
        double average = waits == 0 ? 0 : waitSum / 1000.0 / waits;
        return new MetricsDto(sameMode.size(), totalMeals, average, waitMax / 1000.0, meals);
    }

    public Map<Long, EventDto> currentState() {
        return new TreeMap<>(lastEvents);
    }

    public void reset() {
        events.clear();
        lastEvents.clear();
    }
}
