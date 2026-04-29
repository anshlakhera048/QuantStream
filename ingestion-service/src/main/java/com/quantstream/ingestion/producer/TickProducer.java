package com.quantstream.ingestion.producer;

import com.quantstream.ingestion.config.KafkaTopicConfig;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import java.util.concurrent.CompletableFuture;

@Component
public class TickProducer {

    private static final Logger log = LoggerFactory.getLogger(TickProducer.class);

    private final KafkaTemplate<String, GenericRecord> kafkaTemplate;
    private final KafkaTopicConfig topicConfig;
    private final Counter successCounter;
    private final Counter failureCounter;

    public TickProducer(KafkaTemplate<String, GenericRecord> kafkaTemplate,
                        KafkaTopicConfig topicConfig,
                        MeterRegistry meterRegistry) {
        this.kafkaTemplate = kafkaTemplate;
        this.topicConfig = topicConfig;
        this.successCounter = Counter.builder("ingestion.ticks.produced")
                .tag("status", "success")
                .register(meterRegistry);
        this.failureCounter = Counter.builder("ingestion.ticks.produced")
                .tag("status", "failure")
                .register(meterRegistry);
    }

    public void send(String symbol, GenericRecord tick) {
        ProducerRecord<String, GenericRecord> record =
                new ProducerRecord<>(topicConfig.getTopic(), symbol, tick);

        CompletableFuture<SendResult<String, GenericRecord>> future =
                kafkaTemplate.send(record);

        future.whenComplete((result, ex) -> {
            if (ex != null) {
                log.error("Failed to send tick for symbol={}: {}", symbol, ex.getMessage());
                failureCounter.increment();
                sendToDlq(symbol, tick);
            } else {
                successCounter.increment();
                log.debug("Sent tick for symbol={} to partition={} offset={}",
                        symbol,
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
            }
        });
    }

    public void sendToDlq(String key, Object value) {
        try {
            kafkaTemplate.send(topicConfig.getDlqTopic(), key, null);
            log.warn("Sent message to DLQ for key={}", key);
        } catch (Exception e) {
            log.error("Failed to send to DLQ for key={}: {}", key, e.getMessage());
        }
    }
}
