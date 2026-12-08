package com.philosophers.philosopher_service.dto;

import java.lang.management.ManagementFactory;

// startedAt distingue les redemarrages : l'horloge logique repart alors de 0
public record EventDto(
    long philosopherId,
    String state,
    long logicalClock,
    long startedAt,
    String mode,
    long timestamp
) {
    private static final long STARTED_AT = ManagementFactory.getRuntimeMXBean().getStartTime();

    public EventDto(long philosopherId, String state, long logicalClock) {
        this(philosopherId, state, logicalClock, null);
    }

    public EventDto(long philosopherId, String state, long logicalClock, String mode) {
        this(philosopherId, state, logicalClock, STARTED_AT, mode, System.currentTimeMillis());
    }
}
