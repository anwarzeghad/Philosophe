package com.philosophers.monitor_service.dto;

import java.util.Map;

public record MetricsDto(
    int events,
    int meals,
    double averageWaitSeconds,
    double maxWaitSeconds,
    Map<Long, Integer> mealsByPhilosopher
) {}
