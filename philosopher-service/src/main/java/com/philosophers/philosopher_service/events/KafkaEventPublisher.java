package com.philosophers.philosopher_service.events;

import com.philosophers.philosopher_service.dto.EventDto;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "monitor.transport", havingValue = "kafka")
public class KafkaEventPublisher implements EventPublisher {

    private final KafkaTemplate<String, EventDto> kafka;
    private final String topic;

    public KafkaEventPublisher(KafkaTemplate<String, EventDto> kafka,
                               @Value("${monitor.topic:philosophers-events}") String topic) {
        this.kafka = kafka;
        this.topic = topic;
    }

    @Override
    public void publish(EventDto event) {
        try {
            kafka.send(topic, String.valueOf(event.philosopherId()), event)
                    .whenComplete((result, error) -> {
                        if (error != null) {
                            System.err.println("Échec d'envoi Kafka (" + event.state() + ") : " + error.getMessage());
                        }
                    });
        } catch (Exception e) {
            System.err.println("Kafka indisponible : " + e.getMessage());
        }
    }
}
