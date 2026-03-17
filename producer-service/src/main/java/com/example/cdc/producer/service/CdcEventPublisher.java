package com.example.cdc.producer.service;

import com.example.cdc.producer.model.CdcEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.util.Assert;

@Service
public class CdcEventPublisher {

    private static final Logger log = LoggerFactory.getLogger(CdcEventPublisher.class);

    private final KafkaTemplate<String, CdcEvent> kafkaTemplate;
    private final EventKeyBuilder eventKeyBuilder;

    public CdcEventPublisher(KafkaTemplate<String, CdcEvent> kafkaTemplate, EventKeyBuilder eventKeyBuilder) {
        this.kafkaTemplate = kafkaTemplate;
        this.eventKeyBuilder = eventKeyBuilder;
    }

    public void publish(CdcEvent event) {
        String topic = topicName(event);
        String key = eventKeyBuilder.buildKey(event);
        kafkaTemplate.send(topic, key, event)
                .whenComplete((result, throwable) -> {
                    if (throwable != null) {
                        log.error("Failed to publish {} event for {}.{} to topic {} with key {}",
                                event.eventType(),
                                event.databaseName(),
                                event.tableName(),
                                topic,
                                key,
                                throwable);
                        return;
                    }

                    if (result != null) {
                        log.debug("Published {} event for {}.{} to partition {} offset {}",
                                event.eventType(),
                                event.databaseName(),
                                event.tableName(),
                                result.getRecordMetadata().partition(),
                                result.getRecordMetadata().offset());
                    }
                });
    }

    private String topicName(CdcEvent event) {
        Assert.hasText(event.databaseName(), "CDC event database name must not be blank");
        Assert.hasText(event.tableName(), "CDC event table name must not be blank");
        return event.databaseName() + "." + event.tableName();
    }
}
