package com.example.cdc.consumer.service;

import com.example.cdc.consumer.model.CdcEvent;
import com.example.cdc.consumer.model.CdcEventType;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.util.StringUtils;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * Applies CDC envelopes into PostgreSQL, creating schemas and tables on first use.
 */
@Service
public class PostgresReplicationService {

    private static final Logger log = LoggerFactory.getLogger(PostgresReplicationService.class);

    private final JdbcTemplate jdbcTemplate;
    private final ObjectMapper objectMapper;
    private final ConcurrentMap<String, TableState> tableStateCache = new ConcurrentHashMap<>();

    public PostgresReplicationService(JdbcTemplate jdbcTemplate, ObjectMapper objectMapper) {
        this.jdbcTemplate = jdbcTemplate;
        this.objectMapper = objectMapper;
    }

    public void apply(CdcEvent event) {
        validateEvent(event);

        String schemaName = event.databaseName();
        String tableName = event.tableName();
        Set<String> columns = collectColumns(event.before(), event.after());
        if (columns.isEmpty()) {
            throw new IllegalArgumentException("CDC event for " + tableKey(schemaName, tableName) + " does not contain row values");
        }
        TableState tableState = ensureTable(schemaName, tableName, columns, event.primaryKeyColumns());

        switch (event.eventType()) {
            case INSERT -> upsert(tableState, safeMap(event.after()));
            case UPDATE -> handleUpdate(tableState, safeMap(event.before()), safeMap(event.after()));
            case DELETE -> delete(tableState, safeMap(event.before()));
        }
    }

    private TableState ensureTable(String schemaName, String tableName, Set<String> columns, List<String> primaryKeyColumns) {
        String cacheKey = tableKey(schemaName, tableName);
        return tableStateCache.compute(cacheKey, (key, existing) -> {
            if (existing == null) {
                createSchemaIfNeeded(schemaName);
                createTable(schemaName, tableName, columns, primaryKeyColumns);
                log.info("Created PostgreSQL replica table {} with columns {} and primary key {}",
                        qualifiedTableName(schemaName, tableName),
                        columns,
                        safeList(primaryKeyColumns));
                return new TableState(schemaName, tableName, new LinkedHashSet<>(columns), safeList(primaryKeyColumns));
            }

            Set<String> missingColumns = new LinkedHashSet<>(columns);
            missingColumns.removeAll(existing.columns());
            if (!missingColumns.isEmpty()) {
                addColumns(existing, missingColumns);
                existing.columns().addAll(missingColumns);
                log.info("Added columns {} to PostgreSQL replica table {}",
                        missingColumns,
                        qualifiedTableName(existing.schemaName(), existing.tableName()));
            }
            return existing;
        });
    }

    private void createSchemaIfNeeded(String schemaName) {
        jdbcTemplate.execute("CREATE SCHEMA IF NOT EXISTS " + quoteIdentifier(schemaName));
    }

    private void createTable(String schemaName, String tableName, Set<String> columns, List<String> primaryKeyColumns) {
        if (columns.isEmpty()) {
            return;
        }

        List<String> columnDefinitions = new ArrayList<>();
        for (String column : columns) {
            columnDefinitions.add(quoteIdentifier(column) + " TEXT");
        }

        List<String> primaryKey = safeList(primaryKeyColumns);
        if (!primaryKey.isEmpty()) {
            columnDefinitions.add("PRIMARY KEY (" + joinIdentifiers(primaryKey) + ")");
        }

        jdbcTemplate.execute("CREATE TABLE IF NOT EXISTS "
                + qualifiedTableName(schemaName, tableName)
                + " (" + String.join(", ", columnDefinitions) + ")");
    }

    private void addColumns(TableState tableState, Collection<String> missingColumns) {
        for (String column : missingColumns) {
            jdbcTemplate.execute("ALTER TABLE "
                    + qualifiedTableName(tableState.schemaName(), tableState.tableName())
                    + " ADD COLUMN IF NOT EXISTS " + quoteIdentifier(column) + " TEXT");
        }
    }

    private void handleUpdate(TableState tableState, Map<String, Object> before, Map<String, Object> after) {
        if (!tableState.primaryKeyColumns().isEmpty()) {
            if (primaryKeyChanged(tableState.primaryKeyColumns(), before, after)) {
                deleteByColumns(tableState, pickColumns(before, tableState.primaryKeyColumns()));
            }
            upsert(tableState, after);
            return;
        }

        int updatedRows = updateByBeforeImage(tableState, before, after);
        if (updatedRows == 0 && !after.isEmpty()) {
            upsert(tableState, after);
        }
    }

    private void upsert(TableState tableState, Map<String, Object> values) {
        if (values.isEmpty()) {
            return;
        }

        List<String> orderedColumns = new ArrayList<>(values.keySet());
        List<Object> orderedValues = orderedColumns.stream()
                .map(values::get)
                .map(this::toDatabaseValue)
                .toList();

        String sql = "INSERT INTO "
                + qualifiedTableName(tableState.schemaName(), tableState.tableName())
                + " (" + joinIdentifiers(orderedColumns) + ") VALUES ("
                + String.join(", ", Collections.nCopies(orderedColumns.size(), "?")) + ")";

        if (!tableState.primaryKeyColumns().isEmpty()) {
            List<String> updateAssignments = orderedColumns.stream()
                    .filter(column -> !tableState.primaryKeyColumns().contains(column))
                    .map(column -> quoteIdentifier(column) + " = EXCLUDED." + quoteIdentifier(column))
                    .toList();

            if (updateAssignments.isEmpty()) {
                sql = sql + " ON CONFLICT (" + joinIdentifiers(tableState.primaryKeyColumns()) + ") DO NOTHING";
            } else {
                sql = sql + " ON CONFLICT (" + joinIdentifiers(tableState.primaryKeyColumns()) + ") DO UPDATE SET "
                        + String.join(", ", updateAssignments);
            }
        }

        jdbcTemplate.update(sql, orderedValues.toArray());
    }

    private int updateByBeforeImage(TableState tableState, Map<String, Object> before, Map<String, Object> after) {
        if (before.isEmpty() || after.isEmpty()) {
            return 0;
        }

        List<Object> parameters = new ArrayList<>();
        List<String> assignments = new ArrayList<>();
        for (Map.Entry<String, Object> entry : after.entrySet()) {
            assignments.add(quoteIdentifier(entry.getKey()) + " = ?");
            parameters.add(toDatabaseValue(entry.getValue()));
        }

        String whereClause = buildWhereClause(before, parameters);
        String sql = "UPDATE "
                + qualifiedTableName(tableState.schemaName(), tableState.tableName())
                + " SET " + String.join(", ", assignments)
                + " WHERE " + whereClause;
        return jdbcTemplate.update(sql, parameters.toArray());
    }

    private void delete(TableState tableState, Map<String, Object> before) {
        if (before.isEmpty()) {
            return;
        }

        if (!tableState.primaryKeyColumns().isEmpty()) {
            deleteByColumns(tableState, pickColumns(before, tableState.primaryKeyColumns()));
            return;
        }

        deleteByColumns(tableState, before);
    }

    private void deleteByColumns(TableState tableState, Map<String, Object> values) {
        if (values.isEmpty()) {
            return;
        }

        List<Object> parameters = new ArrayList<>();
        String whereClause = buildWhereClause(values, parameters);
        String sql = "DELETE FROM "
                + qualifiedTableName(tableState.schemaName(), tableState.tableName())
                + " WHERE " + whereClause;
        jdbcTemplate.update(sql, parameters.toArray());
    }

    private String buildWhereClause(Map<String, Object> values, List<Object> parameters) {
        List<String> predicates = new ArrayList<>();
        for (Map.Entry<String, Object> entry : values.entrySet()) {
            if (entry.getValue() == null) {
                predicates.add(quoteIdentifier(entry.getKey()) + " IS NULL");
            } else {
                predicates.add(quoteIdentifier(entry.getKey()) + " = ?");
                parameters.add(toDatabaseValue(entry.getValue()));
            }
        }
        return String.join(" AND ", predicates);
    }

    private boolean primaryKeyChanged(List<String> primaryKeyColumns, Map<String, Object> before, Map<String, Object> after) {
        for (String primaryKeyColumn : primaryKeyColumns) {
            Object beforeValue = before.get(primaryKeyColumn);
            Object afterValue = after.get(primaryKeyColumn);
            if (!java.util.Objects.equals(beforeValue, afterValue)) {
                return true;
            }
        }
        return false;
    }

    private Map<String, Object> pickColumns(Map<String, Object> source, List<String> columns) {
        Map<String, Object> values = new LinkedHashMap<>();
        for (String column : columns) {
            if (source.containsKey(column)) {
                values.put(column, source.get(column));
            }
        }
        return values;
    }

    private Set<String> collectColumns(Map<String, Object> before, Map<String, Object> after) {
        Set<String> columns = new LinkedHashSet<>();
        columns.addAll(safeMap(before).keySet());
        columns.addAll(safeMap(after).keySet());
        return columns;
    }

    private Map<String, Object> safeMap(Map<String, Object> values) {
        return values == null ? Map.of() : values;
    }

    private List<String> safeList(List<String> values) {
        return values == null ? List.of() : List.copyOf(values);
    }

    private Object toDatabaseValue(Object value) {
        if (value == null) {
            return null;
        }

        if (value instanceof String stringValue) {
            return stringValue;
        }

        if (value instanceof Number || value instanceof Boolean) {
            return String.valueOf(value);
        }

        try {
            return objectMapper.writeValueAsString(value);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to serialize CDC field value", e);
        }
    }

    private String joinIdentifiers(Collection<String> identifiers) {
        List<String> quoted = identifiers.stream()
                .map(this::quoteIdentifier)
                .toList();
        return String.join(", ", quoted);
    }

    private String quoteIdentifier(String identifier) {
        return "\"" + identifier.replace("\"", "\"\"") + "\"";
    }

    private String qualifiedTableName(String schemaName, String tableName) {
        return quoteIdentifier(schemaName) + "." + quoteIdentifier(tableName);
    }

    private String tableKey(String schemaName, String tableName) {
        return schemaName + "." + tableName;
    }

    private void validateEvent(CdcEvent event) {
        if (event == null) {
            throw new IllegalArgumentException("CDC event must not be null");
        }
        if (event.eventType() == null) {
            throw new IllegalArgumentException("CDC event type must not be null");
        }
        if (!StringUtils.hasText(event.databaseName())) {
            throw new IllegalArgumentException("CDC event database name must not be blank");
        }
        if (!StringUtils.hasText(event.tableName())) {
            throw new IllegalArgumentException("CDC event table name must not be blank");
        }
    }

    private record TableState(
            String schemaName,
            String tableName,
            Set<String> columns,
            List<String> primaryKeyColumns
    ) {
    }
}
