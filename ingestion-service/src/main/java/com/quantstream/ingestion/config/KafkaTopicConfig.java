package com.quantstream.ingestion.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Configuration;

@Configuration
@ConfigurationProperties(prefix = "ingestion.kafka")
public class KafkaTopicConfig {

    private String topic;
    private String dlqTopic;

    public String getTopic() { return topic; }
    public void setTopic(String topic) { this.topic = topic; }
    public String getDlqTopic() { return dlqTopic; }
    public void setDlqTopic(String dlqTopic) { this.dlqTopic = dlqTopic; }
}
