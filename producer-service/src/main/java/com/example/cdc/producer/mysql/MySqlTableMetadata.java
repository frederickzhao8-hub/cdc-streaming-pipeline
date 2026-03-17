package com.example.cdc.producer.mysql;

import java.util.List;

public record MySqlTableMetadata(
        String databaseName,
        String tableName,
        List<ColumnMetadata> columns,
        List<String> primaryKeyColumns
) {
}
