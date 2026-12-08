package com.philosophers.monitor_service;

import com.philosophers.monitor_service.controller.EventStore;
import com.philosophers.monitor_service.dto.EventDto;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class EventStoreTest {

    private final EventStore store = new EventStore(new SimpleMeterRegistry());

    @Test
    void currentState_keepsHighestClock_evenIfEventsArriveOutOfOrder() {
        store.record(new EventDto(1L, "EATING", 2, 1000L, null));
        store.record(new EventDto(1L, "HUNGRY", 1, 1000L, null));
        assertEquals("EATING", store.currentState().get(1L).state());
    }

    @Test
    void restartedPhilosopher_isShownWithItsNewState() {
        store.record(new EventDto(3L, "HUNGRY", 58, 1000L, null));
        store.record(new EventDto(3L, "EATING", 59, 1000L, null));
        store.record(new EventDto(3L, "HUNGRY", 1, 5000L, null));
        store.record(new EventDto(3L, "EATING", 2, 5000L, null));

        assertEquals("EATING", store.currentState().get(3L).state());
        assertEquals(2, store.currentState().get(3L).logicalClock());
        List<Long> clocks = store.history().get(3L).stream().map(EventDto::logicalClock).toList();
        assertEquals(List.of(58L, 59L, 1L, 2L), clocks);
    }

    @Test
    void metrics_countMealsAndMeasureWaitFromFirstHungry() {
        store.record(new EventDto(1L, "HUNGRY", 1, 1000L, null, 10_000L));
        store.record(new EventDto(1L, "HUNGRY", 2, 1000L, null, 11_000L));
        store.record(new EventDto(1L, "EATING", 3, 1000L, null, 14_000L));
        store.record(new EventDto(1L, "DONE", 4, 1000L, null, 16_000L));
        store.record(new EventDto(2L, "HUNGRY", 1, 1000L, null, 10_000L));
        store.record(new EventDto(2L, "EATING", 2, 1000L, null, 11_000L));
        store.record(new EventDto(2L, "DONE", 3, 1000L, null, 12_000L));
        store.record(new EventDto(2L, "HUNGRY", 4, 1000L, null, 13_000L));

        var m = store.metrics();
        assertEquals(8, m.events());
        assertEquals(2, m.meals());
        assertEquals(java.util.Map.of(1L, 1, 2L, 1), m.mealsByPhilosopher());
        assertEquals(2.5, m.averageWaitSeconds(), 0.001);
        assertEquals(4.0, m.maxWaitSeconds(), 0.001);
    }

    @Test
    void metrics_ignoreWaitsWithoutTimestamp() {
        store.record(new EventDto(1L, "HUNGRY", 1, 1000L, null));
        store.record(new EventDto(1L, "EATING", 2, 1000L, null));
        var m = store.metrics();
        assertEquals(0.0, m.averageWaitSeconds());
        assertEquals(0, m.meals());
    }

    @Test
    void metrics_ignoreEventsLeftOverFromPreviousMode() {
        store.record(new EventDto(1L, "EATING", 141, 1000L, "distributed", 10_000L));
        store.record(new EventDto(1L, "DONE", 142, 1000L, "distributed", 11_000L));
        store.record(new EventDto(1L, "HUNGRY", 1, 5000L, "naive", 20_000L));
        store.record(new EventDto(1L, "EATING", 2, 5000L, "naive", 21_000L));
        store.record(new EventDto(1L, "DONE", 3, 5000L, "naive", 22_000L));

        var m = store.metrics();
        assertEquals(3, m.events());
        assertEquals(1, m.meals());
        assertEquals(1.0, m.averageWaitSeconds(), 0.001);
    }
}
