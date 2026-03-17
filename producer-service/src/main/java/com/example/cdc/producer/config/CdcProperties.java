package com.example.cdc.producer.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Runtime settings for the MySQL binlog reader.
 */
@ConfigurationProperties(prefix = "app.cdc")
public class CdcProperties {

    private boolean enabled = true;
    private String host = "localhost";
    private int port = 3306;
    private String username = "cdc_user";
    private String password = "cdc_password";
    private String database = "inventory";
    private long serverId = 5401L;
    private String snapshotBinlogFilename;
    private long snapshotBinlogPosition = 4L;
    private long reconnectIntervalMillis = 5_000L;

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public String getHost() {
        return host;
    }

    public void setHost(String host) {
        this.host = host;
    }

    public int getPort() {
        return port;
    }

    public void setPort(int port) {
        this.port = port;
    }

    public String getUsername() {
        return username;
    }

    public void setUsername(String username) {
        this.username = username;
    }

    public String getPassword() {
        return password;
    }

    public void setPassword(String password) {
        this.password = password;
    }

    public String getDatabase() {
        return database;
    }

    public void setDatabase(String database) {
        this.database = database;
    }

    public long getServerId() {
        return serverId;
    }

    public void setServerId(long serverId) {
        this.serverId = serverId;
    }

    public String getSnapshotBinlogFilename() {
        return snapshotBinlogFilename;
    }

    public void setSnapshotBinlogFilename(String snapshotBinlogFilename) {
        this.snapshotBinlogFilename = snapshotBinlogFilename;
    }

    public long getSnapshotBinlogPosition() {
        return snapshotBinlogPosition;
    }

    public void setSnapshotBinlogPosition(long snapshotBinlogPosition) {
        this.snapshotBinlogPosition = snapshotBinlogPosition;
    }

    public long getReconnectIntervalMillis() {
        return reconnectIntervalMillis;
    }

    public void setReconnectIntervalMillis(long reconnectIntervalMillis) {
        this.reconnectIntervalMillis = reconnectIntervalMillis;
    }

    public boolean hasBinlogStartPosition() {
        return snapshotBinlogFilename != null && !snapshotBinlogFilename.isBlank();
    }

    public String describeSource() {
        return host + ":" + port + "/" + database;
    }

    public String describeStartPosition() {
        if (!hasBinlogStartPosition()) {
            return "current MySQL position";
        }
        return snapshotBinlogFilename + ":" + snapshotBinlogPosition;
    }
}
