package com.quantstream.loadgen.controller;

import com.quantstream.loadgen.config.LoadGenConfig;
import com.quantstream.loadgen.service.TickGenerator;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

@RestController
@RequestMapping("/loadgen")
public class LoadGenController {

    private final TickGenerator tickGenerator;
    private final LoadGenConfig config;

    public LoadGenController(TickGenerator tickGenerator, LoadGenConfig config) {
        this.tickGenerator = tickGenerator;
        this.config = config;
    }

    @PostMapping("/start")
    public ResponseEntity<Map<String, Object>> start() {
        tickGenerator.start();
        return ResponseEntity.ok(Map.of(
                "status", "started",
                "ratePerSecond", config.getRatePerSecond(),
                "burstMode", config.isBurstMode(),
                "symbols", config.getSymbols()
        ));
    }

    @PostMapping("/stop")
    public ResponseEntity<Map<String, Object>> stop() {
        tickGenerator.stop();
        return ResponseEntity.ok(Map.of(
                "status", "stopped",
                "totalGenerated", tickGenerator.getTotalGenerated()
        ));
    }

    @GetMapping("/status")
    public ResponseEntity<Map<String, Object>> status() {
        return ResponseEntity.ok(Map.of(
                "running", tickGenerator.isRunning(),
                "totalGenerated", tickGenerator.getTotalGenerated(),
                "ratePerSecond", config.getRatePerSecond(),
                "burstMode", config.isBurstMode()
        ));
    }

    @PostMapping("/config")
    public ResponseEntity<Map<String, Object>> updateConfig(
            @RequestParam(required = false) Integer rate,
            @RequestParam(required = false) Boolean burst) {
        if (rate != null && rate > 0) {
            config.setRatePerSecond(rate);
        }
        if (burst != null) {
            config.setBurstMode(burst);
        }
        return ResponseEntity.ok(Map.of(
                "ratePerSecond", config.getRatePerSecond(),
                "burstMode", config.isBurstMode()
        ));
    }
}
