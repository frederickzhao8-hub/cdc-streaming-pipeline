package com.example.cdc.producer.mysql;

public record ColumnMetadata(
        String name,
        String dataType,
        int ordinalPosition
) {
}
