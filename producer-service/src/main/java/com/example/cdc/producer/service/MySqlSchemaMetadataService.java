package com.example.cdc.producer.service;

import com.example.cdc.producer.mysql.ColumnMetadata;
import com.example.cdc.producer.mysql.MySqlTableMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * Resolves table metadata from MySQL so binlog column indexes can be turned into named fields.
 */
@Service
public class MySqlSchemaMetadataService {

    private static final Logger log = LoggerFactory.getLogger(MySqlSchemaMetadataService.class);

    private final JdbcTemplate jdbcTemplate;
    private final ConcurrentMap<String, MySqlTableMetadata> cache = new ConcurrentHashMap<>();

    public MySqlSchemaMetadataService(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    public MySqlTableMetadata getMetadata(String databaseName, String tableName) {
        return cache.computeIfAbsent(cacheKey(databaseName, tableName),
                key -> loadMetadata(databaseName, tableName));
    }

    public MySqlTableMetadata refresh(String databaseName, String tableName) {
        MySqlTableMetadata metadata = loadMetadata(databaseName, tableName);
        cache.put(cacheKey(databaseName, tableName), metadata);
        log.info("Refreshed MySQL metadata for {}.{}", databaseName, tableName);
        return metadata;
    }

    private MySqlTableMetadata loadMetadata(String databaseName, String tableName) {
        List<ColumnMetadata> columns = jdbcTemplate.query("""
                        SELECT column_name, data_type, ordinal_position
                        FROM information_schema.columns
                        WHERE table_schema = ? AND table_name = ?
                        ORDER BY ordinal_position
                        """,
                (rs, rowNum) -> new ColumnMetadata(
                        rs.getString("column_name"),
                        rs.getString("data_type"),
                        rs.getInt("ordinal_position")),
                databaseName,
                tableName);

        if (columns.isEmpty()) {
            throw new IllegalStateException("No metadata found for " + databaseName + "." + tableName);
        }

        List<String> primaryKeyColumns = jdbcTemplate.query("""
                        SELECT kcu.column_name
                        FROM information_schema.table_constraints tc
                        JOIN information_schema.key_column_usage kcu
                          ON tc.constraint_name = kcu.constraint_name
                         AND tc.table_schema = kcu.table_schema
                         AND tc.table_name = kcu.table_name
                        WHERE tc.constraint_type = 'PRIMARY KEY'
                          AND tc.table_schema = ?
                          AND tc.table_name = ?
                        ORDER BY kcu.ordinal_position
                        """,
                (rs, rowNum) -> rs.getString("column_name"),
                databaseName,
                tableName);

        return new MySqlTableMetadata(databaseName, tableName, columns, List.copyOf(primaryKeyColumns));
    }

    private String cacheKey(String databaseName, String tableName) {
        return databaseName + "." + tableName;
    }
}
