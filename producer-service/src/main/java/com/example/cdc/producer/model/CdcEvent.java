package com.example.cdc.producer.model;

import com.fasterxml.jackson.annotation.JsonInclude;

import java.util.List;
import java.util.Map;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record CdcEvent(
        CdcEventType eventType,
        String databaseName,
        String tableName,
        String timestamp,
        List<String> primaryKeyColumns,
        Map<String, Object> before,
        Map<String, Object> after
) {
}
