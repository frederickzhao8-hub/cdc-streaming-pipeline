package com.example.cdc.producer.service;

import com.example.cdc.producer.model.CdcEvent;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.StringJoiner;

/**
 * Builds Kafka record keys so events for the same primary key stay ordered on one partition.
 */
@Component
public class EventKeyBuilder {

    public String buildKey(CdcEvent event) {
        Map<String, Object> sourceValues = event.after() != null && !event.after().isEmpty()
                ? event.after()
                : event.before();

        if (sourceValues == null || sourceValues.isEmpty()) {
            return event.databaseName() + "." + event.tableName() + "." + event.timestamp();
        }

        if (event.primaryKeyColumns() != null
                && !event.primaryKeyColumns().isEmpty()
                && hasPrimaryKeyValues(sourceValues, event)) {
            StringJoiner joiner = new StringJoiner("|");
            for (String primaryKeyColumn : event.primaryKeyColumns()) {
                joiner.add(primaryKeyColumn + "=" + sourceValues.get(primaryKeyColumn));
            }
            return joiner.toString();
        }

        return event.databaseName()
                + "."
                + event.tableName()
                + "."
                + event.eventType()
                + "."
                + event.timestamp();
    }

    private boolean hasPrimaryKeyValues(Map<String, Object> sourceValues, CdcEvent event) {
        for (String primaryKeyColumn : event.primaryKeyColumns()) {
            if (!sourceValues.containsKey(primaryKeyColumn)) {
                return false;
            }
        }
        return true;
    }
}
