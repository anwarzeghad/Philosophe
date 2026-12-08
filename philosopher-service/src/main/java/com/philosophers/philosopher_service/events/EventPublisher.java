package com.philosophers.philosopher_service.events;

import com.philosophers.philosopher_service.dto.EventDto;

public interface EventPublisher {

    void publish(EventDto event);
}
