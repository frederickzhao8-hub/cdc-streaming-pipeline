package com.example.cdc.consumer.service;

import com.example.cdc.consumer.model.CdcEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

@Component
public class CdcKafkaListener {

    private static final Logger log = LoggerFactory.getLogger(CdcKafkaListener.class);

    private final PostgresReplicationService replicationService;

    public CdcKafkaListener(PostgresReplicationService replicationService) {
        this.replicationService = replicationService;
    }

    @KafkaListener(
            id = "cdc-postgres-replicator",
            groupId = "${spring.kafka.consumer.group-id}",
            topicPattern = "${app.replication.topic-pattern}",
            containerFactory = "kafkaListenerContainerFactory")
    public void consume(CdcEvent event, @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {
        try {
            replicationService.apply(event);
            log.debug("Applied {} event from topic {}", event.eventType(), topic);
        } catch (RuntimeException exception) {
            log.error("Failed to apply {} event from topic {} for {}.{} at {}",
                    event.eventType(),
                    topic,
                    event.databaseName(),
                    event.tableName(),
                    event.timestamp(),
                    exception);
            throw exception;
        }
    }
}
