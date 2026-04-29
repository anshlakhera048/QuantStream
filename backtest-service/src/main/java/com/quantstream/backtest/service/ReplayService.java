package com.quantstream.backtest.service;

import com.quantstream.backtest.clock.ReplayClock;
import com.quantstream.backtest.config.BacktestConfig;
import com.quantstream.backtest.model.ReplayStatus;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Async;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Replays historical trades into Kafka with deterministic event-time ordering.
 * Uses ReplayClock for controllable emission timing with pause/resume/stop support.
 */
@Service
public class ReplayService {

    private static final Logger log = LoggerFactory.getLogger(ReplayService.class);

    private final BinanceHistoricalDataService dataService;
    private final KafkaTemplate<String, GenericRecord> kafkaTemplate;
    private final BacktestConfig config;
    private final Counter replayEventsCounter;
    private final Map<String, ReplayStatus> activeJobs = new ConcurrentHashMap<>();
    private final Map<String, ReplayClock> jobClocks = new ConcurrentHashMap<>();
    private final Map<String, Thread> jobThreads = new ConcurrentHashMap<>();
    private final Schema tickSchema;

    public ReplayService(BinanceHistoricalDataService dataService,
                         KafkaTemplate<String, GenericRecord> kafkaTemplate,
                         BacktestConfig config,
                         MeterRegistry meterRegistry) {
        this.dataService = dataService;
        this.kafkaTemplate = kafkaTemplate;
        this.config = config;
        this.replayEventsCounter = Counter.builder("backtest.replay.events_produced")
                .register(meterRegistry);

        String schemaJson = """
            {
              "type": "record",
              "name": "Tick",
              "namespace": "com.quantstream.schema",
              "fields": [
                {"name": "symbol", "type": "string"},
                {"name": "price", "type": "double"},
                {"name": "quantity", "type": "double"},
                {"name": "event_time", "type": "long"},
                {"name": "ingestion_timestamp", "type": "long"}
              ]
            }
            """;
        this.tickSchema = new Schema.Parser().parse(schemaJson);
    }

    /**
     * Starts an async replay job with the given clock mode.
     */
    @Async
    public void startReplay(String jobId, String symbol, long startTime, long endTime,
                            double speed, ReplayClock.Mode clockMode) {
        ReplayStatus status = new ReplayStatus();
        status.setJobId(jobId);
        status.setSymbol(symbol);
        status.setStartTime(startTime);
        status.setEndTime(endTime);
        status.setSpeed(speed);
        status.setState(ReplayStatus.State.RUNNING);
        activeJobs.put(jobId, status);

        // Create clock based on mode
        ReplayClock clock;
        switch (clockMode) {
            case REALTIME -> clock = new ReplayClock(ReplayClock.Mode.REALTIME, 1.0);
            case MAX_THROUGHPUT -> clock = new ReplayClock(ReplayClock.Mode.MAX_THROUGHPUT, speed);
            default -> clock = new ReplayClock(ReplayClock.Mode.ACCELERATED, speed);
        }
        jobClocks.put(jobId, clock);
        jobThreads.put(jobId, Thread.currentThread());

        long startWall = System.currentTimeMillis();

        try {
            log.info("Starting replay job {} for {} [{} - {}] mode={} speed={}x",
                    jobId, symbol, startTime, endTime, clockMode, speed);

            // Fetch historical data
            List<BinanceHistoricalDataService.TradeRecord> trades =
                    dataService.fetchTrades(symbol, startTime, endTime);

            if (trades.isEmpty()) {
                status.setState(ReplayStatus.State.COMPLETED);
                status.setElapsedMs(System.currentTimeMillis() - startWall);
                return;
            }

            // Sort by event time for deterministic replay
            trades.sort((a, b) -> Long.compare(a.eventTime(), b.eventTime()));

            // Replay with clock-controlled timing
            long prevEventTime = trades.get(0).eventTime();
            long eventsProduced = 0;

            for (BinanceHistoricalDataService.TradeRecord trade : trades) {
                // Check for stop (thread interrupt)
                if (Thread.currentThread().isInterrupted()) {
                    status.setState(ReplayStatus.State.FAILED);
                    status.setError("Stopped by user");
                    break;
                }

                // Compute inter-event delay, delegate timing to clock
                long eventTimeDelta = trade.eventTime() - prevEventTime;
                clock.waitForNext(eventTimeDelta);

                // Update state if paused
                if (clock.isPaused()) {
                    status.setState(ReplayStatus.State.PAUSED);
                }
                if (status.getState() == ReplayStatus.State.PAUSED && !clock.isPaused()) {
                    status.setState(ReplayStatus.State.RUNNING);
                }

                // Produce to Kafka — preserve original event_time, add ingestion_timestamp
                GenericRecord tick = new GenericData.Record(tickSchema);
                tick.put("symbol", trade.symbol());
                tick.put("price", trade.price());
                tick.put("quantity", trade.quantity());
                tick.put("event_time", trade.eventTime());
                tick.put("ingestion_timestamp", System.currentTimeMillis());

                ProducerRecord<String, GenericRecord> record =
                        new ProducerRecord<>(config.getKafka().getTopic(), trade.symbol(), tick);
                kafkaTemplate.send(record);

                prevEventTime = trade.eventTime();
                eventsProduced++;
                replayEventsCounter.increment();

                if (eventsProduced % 1000 == 0) {
                    status.setEventsProduced(eventsProduced);
                    log.debug("Replay job {}: produced {} events", jobId, eventsProduced);
                }
            }

            status.setEventsProduced(eventsProduced);
            if (status.getState() == ReplayStatus.State.RUNNING) {
                status.setState(ReplayStatus.State.COMPLETED);
            }
            log.info("Replay job {} completed: {} events in {}ms",
                    jobId, eventsProduced, System.currentTimeMillis() - startWall);

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            status.setState(ReplayStatus.State.FAILED);
            status.setError("Replay interrupted/stopped");
        } catch (Exception e) {
            log.error("Replay job {} failed: {}", jobId, e.getMessage());
            status.setState(ReplayStatus.State.FAILED);
            status.setError(e.getMessage());
        } finally {
            status.setElapsedMs(System.currentTimeMillis() - startWall);
            jobClocks.remove(jobId);
            jobThreads.remove(jobId);
        }
    }

    public void pauseJob(String jobId) {
        ReplayClock clock = jobClocks.get(jobId);
        if (clock != null) {
            clock.pause();
            ReplayStatus status = activeJobs.get(jobId);
            if (status != null) {
                status.setState(ReplayStatus.State.PAUSED);
            }
        }
    }

    public void resumeJob(String jobId) {
        ReplayClock clock = jobClocks.get(jobId);
        if (clock != null) {
            clock.resume();
            ReplayStatus status = activeJobs.get(jobId);
            if (status != null) {
                status.setState(ReplayStatus.State.RUNNING);
            }
        }
    }

    public void stopJob(String jobId) {
        Thread thread = jobThreads.get(jobId);
        if (thread != null) {
            thread.interrupt();
        }
        ReplayStatus status = activeJobs.get(jobId);
        if (status != null) {
            status.setState(ReplayStatus.State.FAILED);
            status.setError("Stopped by user");
        }
    }

    public String createJob() {
        return UUID.randomUUID().toString();
    }

    public ReplayStatus getStatus(String jobId) {
        return activeJobs.get(jobId);
    }

    public Map<String, ReplayStatus> getAllJobs() {
        return activeJobs;
    }
}
}
