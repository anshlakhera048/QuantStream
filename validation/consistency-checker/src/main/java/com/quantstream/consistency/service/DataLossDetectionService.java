package com.quantstream.consistency.service;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.*;
import java.util.concurrent.atomic.AtomicLong;

@Service
public class DataLossDetectionService {

    private static final Logger log = LoggerFactory.getLogger(DataLossDetectionService.class);

    @Value("${kafka.bootstrap-servers}")
    private String kafkaBootstrapServers;

    @Value("${clickhouse.url}")
    private String clickhouseUrl;

    @Value("${kafka.topic:ticks}")
    private String topic;

    private final AtomicLong kafkaMessageCount = new AtomicLong(0);
    private final AtomicLong clickhouseRowCount = new AtomicLong(0);
    private final AtomicLong lossEstimate = new AtomicLong(0);

    private volatile LossReport latestReport;

    public DataLossDetectionService(MeterRegistry registry) {
        Gauge.builder("consistency.kafka.total.messages", kafkaMessageCount, AtomicLong::get)
                .description("Total messages in Kafka topic")
                .register(registry);
        Gauge.builder("consistency.clickhouse.total.rows", clickhouseRowCount, AtomicLong::get)
                .description("Total rows in ClickHouse features table")
                .register(registry);
        Gauge.builder("consistency.data.loss.estimate", lossEstimate, AtomicLong::get)
                .description("Estimated data loss (Kafka messages - ClickHouse rows)")
                .register(registry);
    }

    @Scheduled(fixedDelayString = "${consistency.check.interval:60000}")
    public void detectDataLoss() {
        log.info("Running data loss detection check...");
        try {
            long kafkaTotal = getKafkaMessageCount();
            long chTotal = getClickHouseRowCount();

            kafkaMessageCount.set(kafkaTotal);
            clickhouseRowCount.set(chTotal);

            // Note: ClickHouse has aggregated features (windowed), so we expect fewer rows
            // than raw Kafka messages. We track the ratio for anomaly detection.
            long diff = kafkaTotal - chTotal;
            lossEstimate.set(Math.max(0, diff));

            latestReport = new LossReport(
                    kafkaTotal, chTotal, diff,
                    chTotal > 0 ? (double) chTotal / kafkaTotal : 0.0,
                    System.currentTimeMillis()
            );

            log.info("Loss check: kafka={}, clickhouse={}, diff={}, ratio={:.4f}",
                    kafkaTotal, chTotal, diff, latestReport.ratio());

        } catch (Exception e) {
            log.error("Data loss detection failed: {}", e.getMessage());
        }
    }

    private long getKafkaMessageCount() throws Exception {
        Properties props = new Properties();
        props.put("bootstrap.servers", kafkaBootstrapServers);
        props.put("request.timeout.ms", "5000");
        props.put("default.api.timeout.ms", "10000");

        try (AdminClient admin = AdminClient.create(props)) {
            List<TopicPartition> partitions = admin.describeTopics(List.of(topic))
                    .allTopicNames().get().get(topic)
                    .partitions().stream()
                    .map(p -> new TopicPartition(topic, p.partition()))
                    .toList();

            Map<TopicPartition, OffsetSpec> latestSpec = new HashMap<>();
            Map<TopicPartition, OffsetSpec> earliestSpec = new HashMap<>();
            for (TopicPartition tp : partitions) {
                latestSpec.put(tp, OffsetSpec.latest());
                earliestSpec.put(tp, OffsetSpec.earliest());
            }

            Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> latest =
                    admin.listOffsets(latestSpec).all().get();
            Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> earliest =
                    admin.listOffsets(earliestSpec).all().get();

            long total = 0;
            for (TopicPartition tp : partitions) {
                total += latest.get(tp).offset() - earliest.get(tp).offset();
            }
            return total;
        }
    }

    private long getClickHouseRowCount() throws Exception {
        try (Connection conn = DriverManager.getConnection(clickhouseUrl);
             Statement stmt = conn.createStatement()) {
            ResultSet rs = stmt.executeQuery("SELECT count(*) as cnt FROM quantstream.features");
            if (rs.next()) {
                return rs.getLong("cnt");
            }
            return 0;
        }
    }

    public LossReport getLatestReport() {
        return latestReport;
    }

    public record LossReport(long kafkaMessages, long clickhouseRows, long difference,
                             double ratio, long checkedAt) {}
}
