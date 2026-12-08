package com.philosophers.monitor_service.controller;

import com.philosophers.monitor_service.dto.EventDto;
import com.philosophers.monitor_service.dto.MetricsDto;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/events")
public class MonitorController {

    private final EventStore store;

    public MonitorController(EventStore store) {
        this.store = store;
    }

    @PostMapping
    public void receiveEvent(@RequestBody EventDto event) {
        store.record(event);
    }

    @GetMapping
    public Map<Long, List<EventDto>> history() {
        return store.history();
    }

    @GetMapping("/state")
    public Map<Long, EventDto> currentState() {
        return store.currentState();
    }

    @GetMapping("/metrics")
    public MetricsDto metrics() {
        return store.metrics();
    }

    @DeleteMapping
    public void reset() {
        store.reset();
    }
}
