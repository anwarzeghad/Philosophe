package com.philosophers.monitor_service.dto;

public record EventDto(
    Long philosopherId,
    String state,
    long logicalClock,
    Long startedAt,
    String mode,
    Long timestamp
) {
    public EventDto {
        startedAt = startedAt == null ? 0L : startedAt;
        timestamp = timestamp == null ? 0L : timestamp;
    }

    public EventDto(Long philosopherId, String state, long logicalClock, Long startedAt, String mode) {
        this(philosopherId, state, logicalClock, startedAt, mode, null);
    }
}
