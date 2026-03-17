package com.example.cdc.producer;

import com.example.cdc.producer.config.CdcProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

@SpringBootApplication
@EnableConfigurationProperties(CdcProperties.class)
public class ProducerServiceApplication {

    private static final Logger log = LoggerFactory.getLogger(ProducerServiceApplication.class);

    public static void main(String[] args) {
        SpringApplication.run(ProducerServiceApplication.class, args);
    }

    @Bean
    ApplicationRunner producerStartupSummary(CdcProperties cdcProperties,
                                             @Value("${spring.kafka.bootstrap-servers}") String kafkaBootstrapServers) {
        return args -> log.info("Producer service ready: mysqlSource={} kafkaBootstrapServers={} topicStrategy=db.table",
                cdcProperties.describeSource(),
                kafkaBootstrapServers);
    }
}
