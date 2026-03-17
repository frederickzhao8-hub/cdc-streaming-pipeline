package com.example.cdc.producer.service;

import com.example.cdc.producer.config.CdcProperties;
import com.example.cdc.producer.model.CdcEvent;
import com.example.cdc.producer.model.CdcEventType;
import com.example.cdc.producer.mysql.ColumnMetadata;
import com.example.cdc.producer.mysql.MySqlTableMetadata;
import com.github.shyiko.mysql.binlog.BinaryLogClient;
import com.github.shyiko.mysql.binlog.event.DeleteRowsEventData;
import com.github.shyiko.mysql.binlog.event.Event;
import com.github.shyiko.mysql.binlog.event.EventData;
import com.github.shyiko.mysql.binlog.event.TableMapEventData;
import com.github.shyiko.mysql.binlog.event.UpdateRowsEventData;
import com.github.shyiko.mysql.binlog.event.WriteRowsEventData;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Service;
import org.springframework.util.StringUtils;

import java.io.Serializable;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Base64;
import java.util.BitSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.StringJoiner;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * Streams MySQL row events from the binlog and turns them into CDC envelopes for Kafka.
 */
@Service
public class BinlogCdcReader implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(BinlogCdcReader.class);
    private static final DateTimeFormatter UTC_FORMATTER = DateTimeFormatter.ISO_OFFSET_DATE_TIME;

    private final CdcProperties properties;
    private final MySqlSchemaMetadataService metadataService;
    private final CdcEventPublisher eventPublisher;
    private final ExecutorService executorService = Executors.newSingleThreadExecutor(r -> {
        Thread thread = new Thread(r, "mysql-binlog-client");
        return thread;
    });
    private final ConcurrentMap<Long, TableMapEventData> tableMappings = new ConcurrentHashMap<>();

    private volatile boolean running;
    private volatile BinaryLogClient client;

    public BinlogCdcReader(CdcProperties properties,
                           MySqlSchemaMetadataService metadataService,
                           CdcEventPublisher eventPublisher) {
        this.properties = properties;
        this.metadataService = metadataService;
        this.eventPublisher = eventPublisher;
    }

    @Override
    public void start() {
        if (running) {
            return;
        }

        if (!properties.isEnabled()) {
            log.info("MySQL CDC reader is disabled via app.cdc.enabled=false");
            return;
        }

        validateConfiguration();
        running = true;
        executorService.submit(this::connectLoop);
        log.info("Starting MySQL CDC reader: source={} serverId={} startPosition={}",
                properties.describeSource(),
                properties.getServerId(),
                properties.describeStartPosition());
    }

    @Override
    public void stop() {
        running = false;

        BinaryLogClient activeClient = client;
        if (activeClient != null) {
            try {
                activeClient.disconnect();
            } catch (Exception e) {
                log.debug("Error while disconnecting MySQL binlog client", e);
            }
        }

        executorService.shutdownNow();
        try {
            if (!executorService.awaitTermination(5, TimeUnit.SECONDS)) {
                log.warn("Timed out waiting for the binlog client thread to stop");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public boolean isAutoStartup() {
        return true;
    }

    @Override
    public int getPhase() {
        return Integer.MAX_VALUE;
    }

    private void connectLoop() {
        while (running && !Thread.currentThread().isInterrupted()) {
            try {
                BinaryLogClient activeClient = buildClient();
                client = activeClient;
                activeClient.connect();
            } catch (Exception exception) {
                if (!running) {
                    break;
                }
                log.error("MySQL binlog stream for {} disconnected, retrying in {} ms",
                        properties.describeSource(),
                        properties.getReconnectIntervalMillis(),
                        exception);
                sleepQuietly(properties.getReconnectIntervalMillis());
            }
        }
    }

    private BinaryLogClient buildClient() {
        BinaryLogClient binaryLogClient = new BinaryLogClient(
                properties.getHost(),
                properties.getPort(),
                properties.getUsername(),
                properties.getPassword());
        binaryLogClient.setServerId(properties.getServerId());
        binaryLogClient.setKeepAlive(true);

        if (properties.hasBinlogStartPosition()) {
            binaryLogClient.setBinlogFilename(properties.getSnapshotBinlogFilename());
            binaryLogClient.setBinlogPosition(properties.getSnapshotBinlogPosition());
        }

        binaryLogClient.registerEventListener(this::handleEvent);
        return binaryLogClient;
    }

    private void handleEvent(Event event) {
        if (event == null || event.getData() == null) {
            return;
        }

        EventData eventData = event.getData();
        if (eventData instanceof TableMapEventData tableMapEventData) {
            tableMappings.put(tableMapEventData.getTableId(), tableMapEventData);
            return;
        }

        Instant eventTimestamp = Instant.ofEpochMilli(event.getHeader().getTimestamp());

        if (eventData instanceof WriteRowsEventData writeRowsEventData) {
            publishInsertEvents(writeRowsEventData, eventTimestamp);
            return;
        }

        if (eventData instanceof UpdateRowsEventData updateRowsEventData) {
            publishUpdateEvents(updateRowsEventData, eventTimestamp);
            return;
        }

        if (eventData instanceof DeleteRowsEventData deleteRowsEventData) {
            publishDeleteEvents(deleteRowsEventData, eventTimestamp);
        }
    }

    private void publishInsertEvents(WriteRowsEventData eventData, Instant timestamp) {
        TableContext tableContext = resolveTableContext(eventData.getTableId());
        if (tableContext == null) {
            return;
        }

        for (Serializable[] row : eventData.getRows()) {
            Map<String, Object> after = mapRow(tableContext.metadata(), row, eventData.getIncludedColumns());
            eventPublisher.publish(new CdcEvent(
                    CdcEventType.INSERT,
                    tableContext.databaseName(),
                    tableContext.tableName(),
                    formatEventTimestamp(timestamp),
                    tableContext.metadata().primaryKeyColumns(),
                    null,
                    after));
        }
    }

    private void publishUpdateEvents(UpdateRowsEventData eventData, Instant timestamp) {
        TableContext tableContext = resolveTableContext(eventData.getTableId());
        if (tableContext == null) {
            return;
        }

        for (Map.Entry<Serializable[], Serializable[]> rowEntry : eventData.getRows()) {
            Map<String, Object> before = mapRow(
                    tableContext.metadata(),
                    rowEntry.getKey(),
                    eventData.getIncludedColumnsBeforeUpdate());
            Map<String, Object> after = mapRow(
                    tableContext.metadata(),
                    rowEntry.getValue(),
                    eventData.getIncludedColumns());
            eventPublisher.publish(new CdcEvent(
                    CdcEventType.UPDATE,
                    tableContext.databaseName(),
                    tableContext.tableName(),
                    formatEventTimestamp(timestamp),
                    tableContext.metadata().primaryKeyColumns(),
                    before,
                    after));
        }
    }

    private void publishDeleteEvents(DeleteRowsEventData eventData, Instant timestamp) {
        TableContext tableContext = resolveTableContext(eventData.getTableId());
        if (tableContext == null) {
            return;
        }

        for (Serializable[] row : eventData.getRows()) {
            Map<String, Object> before = mapRow(tableContext.metadata(), row, eventData.getIncludedColumns());
            eventPublisher.publish(new CdcEvent(
                    CdcEventType.DELETE,
                    tableContext.databaseName(),
                    tableContext.tableName(),
                    formatEventTimestamp(timestamp),
                    tableContext.metadata().primaryKeyColumns(),
                    before,
                    null));
        }
    }

    private TableContext resolveTableContext(long tableId) {
        TableMapEventData tableMapEventData = tableMappings.get(tableId);
        if (tableMapEventData == null) {
            log.debug("Ignoring row event because table mapping {} is missing", tableId);
            return null;
        }

        String databaseName = tableMapEventData.getDatabase();
        if (properties.getDatabase() != null
                && !properties.getDatabase().isBlank()
                && !Objects.equals(properties.getDatabase(), databaseName)) {
            return null;
        }

        String tableName = tableMapEventData.getTable();
        MySqlTableMetadata metadata = metadataService.getMetadata(databaseName, tableName);
        return new TableContext(databaseName, tableName, metadata);
    }

    private Map<String, Object> mapRow(MySqlTableMetadata metadata, Serializable[] values, BitSet includedColumns) {
        MySqlTableMetadata effectiveMetadata = metadata;
        int expectedColumns = includedColumns == null ? metadata.columns().size() : includedColumns.cardinality();
        if (values.length != expectedColumns) {
            log.info("Refreshing MySQL metadata for {} because the row image size changed from {} to {} columns",
                    qualifiedTableName(metadata.databaseName(), metadata.tableName()),
                    expectedColumns,
                    values.length);
            effectiveMetadata = metadataService.refresh(metadata.databaseName(), metadata.tableName());
        }

        Map<String, Object> row = new LinkedHashMap<>();
        List<ColumnMetadata> columns = effectiveMetadata.columns();
        int valueIndex = 0;

        if (includedColumns == null) {
            for (int columnIndex = 0; columnIndex < Math.min(values.length, columns.size()); columnIndex++) {
                row.put(columns.get(columnIndex).name(), normalizeValue(values[columnIndex]));
            }
            return row;
        }

        for (int columnIndex = includedColumns.nextSetBit(0);
             columnIndex >= 0 && columnIndex < columns.size() && valueIndex < values.length;
             columnIndex = includedColumns.nextSetBit(columnIndex + 1)) {
            row.put(columns.get(columnIndex).name(), normalizeValue(values[valueIndex++]));
        }

        return row;
    }

    private Object normalizeValue(Object value) {
        if (value == null
                || value instanceof String
                || value instanceof Number
                || value instanceof Boolean) {
            return value;
        }

        if (value instanceof byte[] bytes) {
            String printable = new String(bytes, StandardCharsets.UTF_8);
            boolean mostlyPrintable = printable.chars().allMatch(ch -> ch >= 32 && ch < 127);
            return mostlyPrintable ? printable : Base64.getEncoder().encodeToString(bytes);
        }

        if (value instanceof BigDecimal bigDecimal) {
            return bigDecimal.stripTrailingZeros().toPlainString();
        }

        if (value instanceof java.util.Date date) {
            return UTC_FORMATTER.format(date.toInstant().atOffset(ZoneOffset.UTC));
        }

        if (value instanceof BitSet bitSet) {
            StringJoiner joiner = new StringJoiner(",", "[", "]");
            bitSet.stream().forEach(bit -> joiner.add(String.valueOf(bit)));
            return joiner.toString();
        }

        if (value.getClass().isEnum()) {
            return value.toString();
        }

        return String.valueOf(value);
    }

    private String formatEventTimestamp(Instant timestamp) {
        return UTC_FORMATTER.format(timestamp.atOffset(ZoneOffset.UTC));
    }

    private void validateConfiguration() {
        if (!StringUtils.hasText(properties.getHost())) {
            throw new IllegalStateException("app.cdc.host must not be blank");
        }
        if (!StringUtils.hasText(properties.getUsername())) {
            throw new IllegalStateException("app.cdc.username must not be blank");
        }
        if (properties.getPort() <= 0) {
            throw new IllegalStateException("app.cdc.port must be greater than 0");
        }
        if (properties.getServerId() <= 0) {
            throw new IllegalStateException("app.cdc.server-id must be greater than 0");
        }
    }

    private String qualifiedTableName(String databaseName, String tableName) {
        return databaseName + "." + tableName;
    }

    private void sleepQuietly(long durationMillis) {
        try {
            Thread.sleep(durationMillis);
        } catch (InterruptedException interruptedException) {
            Thread.currentThread().interrupt();
        }
    }

    private record TableContext(
            String databaseName,
            String tableName,
            MySqlTableMetadata metadata
    ) {
    }
}
