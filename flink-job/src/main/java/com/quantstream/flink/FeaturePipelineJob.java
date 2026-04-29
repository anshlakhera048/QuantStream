package com.quantstream.flink;

import com.quantstream.flink.function.FeatureAggregateFunction;
import com.quantstream.flink.function.FeatureWindowFunction;
import com.quantstream.flink.function.MetricsMapFunction;
import com.quantstream.flink.function.BackpressureMonitorFunction;
import com.quantstream.flink.checkpoint.CheckpointMonitorFunction;
import com.quantstream.flink.model.FeatureResult;
import com.quantstream.flink.model.TickEvent;
import com.quantstream.flink.sink.ClickHouseSink;
import com.quantstream.flink.sink.RedisSink;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.api.common.eventtime.SerializableTimestampAssigner;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.contrib.streaming.state.EmbeddedRocksDBStateBackend;
import org.apache.flink.formats.avro.registry.confluent.ConfluentRegistryAvroDeserializationSchema;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.SlidingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;

public class FeaturePipelineJob {

    private static final Logger log = LoggerFactory.getLogger(FeaturePipelineJob.class);

    public static void main(String[] args) throws Exception {
        final String kafkaBootstrap = getEnv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
        final String schemaRegistryUrl = getEnv("SCHEMA_REGISTRY_URL", "http://localhost:8081");
        final String redisHost = getEnv("REDIS_HOST", "localhost");
        final int redisPort = Integer.parseInt(getEnv("REDIS_PORT", "6379"));
        final String clickhouseUrl = getEnv("CLICKHOUSE_URL", "jdbc:clickhouse://localhost:8123/quantstream");

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // State backend: RocksDB
        env.setStateBackend(new EmbeddedRocksDBStateBackend(true));

        // Checkpointing
        env.enableCheckpointing(5000, CheckpointingMode.EXACTLY_ONCE);
        CheckpointConfig checkpointConfig = env.getCheckpointConfig();
        checkpointConfig.setMinPauseBetweenCheckpoints(2000);
        checkpointConfig.setCheckpointTimeout(60000);
        checkpointConfig.setMaxConcurrentCheckpoints(1);
        checkpointConfig.setExternalizedCheckpointCleanup(
                CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);

        // Kafka Source
        KafkaSource<GenericRecord> kafkaSource = KafkaSource.<GenericRecord>builder()
                .setBootstrapServers(kafkaBootstrap)
                .setTopics("ticks")
                .setGroupId("flink-feature-pipeline")
                .setStartingOffsets(OffsetsInitializer.latest())
                .setValueOnlyDeserializer(
                        ConfluentRegistryAvroDeserializationSchema.forGeneric(
                                org.apache.avro.Schema.parse("""
                                    {
                                      "type": "record",
                                      "name": "Tick",
                                      "namespace": "com.quantstream.schema",
                                      "fields": [
                                        {"name": "symbol", "type": "string"},
                                        {"name": "price", "type": "double"},
                                        {"name": "quantity", "type": "double"},
                                        {"name": "event_time", "type": "long"},
                                        {"name": "ingestion_timestamp", "type": ["null", "long"], "default": null}
                                      ]
                                    }
                                    """),
                                schemaRegistryUrl
                        )
                )
                .build();

        // Watermark strategy: bounded out-of-orderness 2 seconds
        WatermarkStrategy<GenericRecord> watermarkStrategy = WatermarkStrategy
                .<GenericRecord>forBoundedOutOfOrderness(Duration.ofSeconds(2))
                .withTimestampAssigner((SerializableTimestampAssigner<GenericRecord>)
                        (record, timestamp) -> (Long) record.get("event_time"))
                .withIdleness(Duration.ofSeconds(30));

        // Source stream
        DataStream<GenericRecord> tickStream = env.fromSource(
                kafkaSource, watermarkStrategy, "Kafka-Ticks-Source");

        // Map to internal model
        DataStream<TickEvent> events = tickStream.map(record -> {
            Long ingestionTs = record.get("ingestion_timestamp") != null
                    ? (Long) record.get("ingestion_timestamp") : 0L;
            return new TickEvent(
                record.get("symbol").toString(),
                (Double) record.get("price"),
                (Double) record.get("quantity"),
                (Long) record.get("event_time"),
                ingestionTs
            );
        }).returns(TickEvent.class);

        // Add metrics instrumentation
        DataStream<TickEvent> instrumentedEvents = events
                .map(new MetricsMapFunction())
                .name("Metrics-Instrumentation");

        // Backpressure & lag monitoring
        DataStream<TickEvent> monitoredEvents = instrumentedEvents
                .map(new BackpressureMonitorFunction())
                .name("Backpressure-Monitor");

        // Checkpoint & state monitoring
        DataStream<TickEvent> checkpointedEvents = monitoredEvents
                .map(new CheckpointMonitorFunction<TickEvent>())
                .name("Checkpoint-Monitor");

        // Keyed stream with sliding window aggregation
        DataStream<FeatureResult> features = checkpointedEvents
                .keyBy(TickEvent::getSymbol)
                .window(SlidingEventTimeWindows.of(Time.seconds(60), Time.seconds(5)))
                .aggregate(new FeatureAggregateFunction(), new FeatureWindowFunction());

        // Redis Sink
        features.addSink(new RedisSink(redisHost, redisPort))
                .name("Redis-Sink");

        // ClickHouse Sink
        features.addSink(new ClickHouseSink(clickhouseUrl))
                .name("ClickHouse-Sink");

        log.info("Starting QuantStream Feature Pipeline");
        env.execute("QuantStream-Feature-Pipeline");
    }

    private static String getEnv(String key, String defaultValue) {
        String value = System.getenv(key);
        return value != null ? value : defaultValue;
    }
}
