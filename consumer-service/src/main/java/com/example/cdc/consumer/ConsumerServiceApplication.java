package com.example.cdc.consumer;

import com.example.cdc.consumer.config.ReplicationProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

@SpringBootApplication
@EnableConfigurationProperties(ReplicationProperties.class)
public class ConsumerServiceApplication {

    private static final Logger log = LoggerFactory.getLogger(ConsumerServiceApplication.class);

    public static void main(String[] args) {
        SpringApplication.run(ConsumerServiceApplication.class, args);
    }

    @Bean
    ApplicationRunner consumerStartupSummary(ReplicationProperties replicationProperties,
                                             @Value("${spring.kafka.bootstrap-servers}") String kafkaBootstrapServers,
                                             @Value("${spring.datasource.url}") String postgresUrl) {
        return args -> log.info("Consumer service ready: topicPattern={} kafkaBootstrapServers={} postgresTarget={}",
                replicationProperties.getTopicPattern(),
                kafkaBootstrapServers,
                postgresUrl);
    }
}
