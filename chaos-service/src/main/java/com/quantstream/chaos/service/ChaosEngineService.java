package com.quantstream.chaos.service;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@Service
public class ChaosEngineService {

    private static final Logger log = LoggerFactory.getLogger(ChaosEngineService.class);

    @Value("${chaos.docker.compose.project:quantstream}")
    private String composeProject;

    private final Timer recoveryTimer;
    private final Map<String, ChaosEvent> eventHistory = new ConcurrentHashMap<>();

    public ChaosEngineService(MeterRegistry registry) {
        this.recoveryTimer = Timer.builder("chaos.recovery.time")
                .description("Time taken for services to recover after chaos injection")
                .register(registry);
    }

    public ChaosEvent stopKafka() {
        return executeDockerAction("kafka", "stop", "qs-kafka");
    }

    public ChaosEvent startKafka() {
        return executeDockerAction("kafka", "start", "qs-kafka");
    }

    public ChaosEvent stopRedis() {
        return executeDockerAction("redis", "stop", "qs-redis");
    }

    public ChaosEvent startRedis() {
        return executeDockerAction("redis", "start", "qs-redis");
    }

    public ChaosEvent restartFlink() {
        log.warn("CHAOS: Restarting Flink JobManager...");
        Instant start = Instant.now();

        String output = runDockerCommand("restart", "qs-flink-jobmanager");
        Duration duration = Duration.between(start, Instant.now());
        recoveryTimer.record(duration);

        ChaosEvent event = new ChaosEvent("flink", "restart", true, output,
                duration.toMillis(), System.currentTimeMillis());
        eventHistory.put("flink-" + System.currentTimeMillis(), event);

        log.info("CHAOS: Flink restart completed in {}ms", duration.toMillis());
        return event;
    }

    private ChaosEvent executeDockerAction(String service, String action, String container) {
        log.warn("CHAOS: {} {}", action, service);
        Instant start = Instant.now();

        String output = runDockerCommand(action, container);
        Duration duration = Duration.between(start, Instant.now());

        boolean success = !output.contains("Error") && !output.contains("error");
        ChaosEvent event = new ChaosEvent(service, action, success, output,
                duration.toMillis(), System.currentTimeMillis());
        eventHistory.put(service + "-" + System.currentTimeMillis(), event);

        if (success) {
            log.info("CHAOS: {} {} completed in {}ms", action, service, duration.toMillis());
        } else {
            log.error("CHAOS: {} {} failed: {}", action, service, output);
        }

        return event;
    }

    private String runDockerCommand(String action, String container) {
        try {
            ProcessBuilder pb = new ProcessBuilder("docker", action, container);
            pb.redirectErrorStream(true);
            Process process = pb.start();

            StringBuilder output = new StringBuilder();
            try (BufferedReader reader = new BufferedReader(new InputStreamReader(process.getInputStream()))) {
                String line;
                while ((line = reader.readLine()) != null) {
                    output.append(line).append("\n");
                }
            }

            int exitCode = process.waitFor();
            if (exitCode != 0) {
                output.append("Exit code: ").append(exitCode);
            }
            return output.toString().trim();
        } catch (Exception e) {
            log.error("Docker command failed: {}", e.getMessage());
            return "Error: " + e.getMessage();
        }
    }

    public Map<String, ChaosEvent> getEventHistory() {
        return eventHistory;
    }

    public record ChaosEvent(String service, String action, boolean success,
                             String output, long durationMs, long timestamp) {}
}
