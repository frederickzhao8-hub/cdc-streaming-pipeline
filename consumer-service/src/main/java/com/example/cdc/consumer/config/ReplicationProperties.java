package com.example.cdc.consumer.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Runtime settings for applying CDC topics into PostgreSQL.
 */
@ConfigurationProperties(prefix = "app.replication")
public class ReplicationProperties {

    private String topicPattern = "[^.]+\\.[^.]+";

    public String getTopicPattern() {
        return topicPattern;
    }

    public void setTopicPattern(String topicPattern) {
        this.topicPattern = topicPattern;
    }
}
