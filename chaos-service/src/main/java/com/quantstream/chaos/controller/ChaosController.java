package com.quantstream.chaos.controller;

import com.quantstream.chaos.service.ChaosEngineService;
import com.quantstream.chaos.service.RecoveryObserver;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

@RestController
@RequestMapping("/chaos")
public class ChaosController {

    private final ChaosEngineService chaosEngine;
    private final RecoveryObserver recoveryObserver;

    @Value("${clickhouse.url:jdbc:clickhouse://clickhouse:8123/quantstream}")
    private String clickhouseUrl;

    public ChaosController(ChaosEngineService chaosEngine, RecoveryObserver recoveryObserver) {
        this.chaosEngine = chaosEngine;
        this.recoveryObserver = recoveryObserver;
    }

    @PostMapping("/kafka/down")
    public ChaosEngineService.ChaosEvent kafkaDown() {
        return chaosEngine.stopKafka();
    }

    @PostMapping("/kafka/up")
    public ChaosEngineService.ChaosEvent kafkaUp() {
        return chaosEngine.startKafka();
    }

    @PostMapping("/redis/down")
    public ChaosEngineService.ChaosEvent redisDown() {
        return chaosEngine.stopRedis();
    }

    @PostMapping("/redis/up")
    public ChaosEngineService.ChaosEvent redisUp() {
        return chaosEngine.startRedis();
    }

    @PostMapping("/flink/restart")
    public ChaosEngineService.ChaosEvent flinkRestart() {
        return chaosEngine.restartFlink();
    }

    @GetMapping("/history")
    public Map<String, ChaosEngineService.ChaosEvent> getHistory() {
        return chaosEngine.getEventHistory();
    }

    @PostMapping("/recovery/measure")
    public RecoveryObserver.RecoveryReport measureRecovery(
            @RequestParam String service,
            @RequestParam String healthUrl,
            @RequestParam(defaultValue = "60") int timeoutSeconds) {
        return recoveryObserver.measureRecovery(service, healthUrl, timeoutSeconds);
    }

    @GetMapping("/recovery/reports")
    public Map<String, RecoveryObserver.RecoveryReport> getRecoveryReports() {
        return recoveryObserver.getReports();
    }

    @GetMapping("/recovery/consistency")
    public RecoveryObserver.ConsistencyReport checkConsistency() {
        return recoveryObserver.checkPostRecoveryConsistency(clickhouseUrl);
    }
}
