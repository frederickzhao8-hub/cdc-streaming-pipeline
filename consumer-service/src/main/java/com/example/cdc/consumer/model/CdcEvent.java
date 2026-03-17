package com.example.cdc.consumer.model;

import java.util.List;
import java.util.Map;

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
