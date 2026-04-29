package com.quantstream.feature.controller;

import com.quantstream.feature.model.FeatureVector;
import com.quantstream.feature.model.SignalResponse;
import com.quantstream.feature.service.FeatureStoreService;
import com.quantstream.feature.service.SignalService;
import io.micrometer.core.annotation.Timed;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.client.RestTemplate;

import java.util.Map;

@RestController
public class FeatureController {

    private final FeatureStoreService featureStoreService;
    private final SignalService signalService;
    private final RestTemplate restTemplate;
    private final String backtestServiceUrl;
    private final DistributionSummary e2eLatency;

    public FeatureController(FeatureStoreService featureStoreService,
                             SignalService signalService,
                             MeterRegistry meterRegistry,
                             @Value("${backtest.service.url:http://localhost:8084}") String backtestServiceUrl) {
        this.featureStoreService = featureStoreService;
        this.signalService = signalService;
        this.restTemplate = new RestTemplate();
        this.backtestServiceUrl = backtestServiceUrl;
        this.e2eLatency = DistributionSummary.builder("feature.e2e.latency.ms")
                .description("End-to-end latency from ingestion to API read")
                .publishPercentiles(0.5, 0.95, 0.99)
                .register(meterRegistry);
    }

    @Timed(value = "feature.api.latency", description = "Feature API request latency")
    @GetMapping("/features/{symbol}")
    public ResponseEntity<FeatureVector> getFeatures(@PathVariable String symbol) {
        return featureStoreService.getLatestFeatures(symbol)
                .map(feature -> {
                    long latency = feature.getEndToEndLatencyMs();
                    if (latency >= 0) {
                        e2eLatency.record(latency);
                    }
                    return ResponseEntity.ok(feature);
                })
                .orElse(ResponseEntity.notFound().build());
    }

    @Timed(value = "signal.api.latency", description = "Signal API request latency")
    @GetMapping("/signal/{symbol}")
    public ResponseEntity<SignalResponse> getSignal(
            @PathVariable String symbol,
            @RequestParam(required = false) String strategy) {
        return signalService.generateSignal(symbol, strategy)
                .map(ResponseEntity::ok)
                .orElse(ResponseEntity.notFound().build());
    }

    /**
     * Triggers a backtest replay by proxying to the backtest-service.
     */
    @GetMapping("/backtest/run")
    public ResponseEntity<String> runBacktest(
            @RequestParam String symbol,
            @RequestParam long start,
            @RequestParam long end,
            @RequestParam(defaultValue = "1.0") double speed) {
        String url = String.format("%s/backtest/run?symbol=%s&start=%d&end=%d&speed=%.1f",
                backtestServiceUrl, symbol, start, end, speed);
        try {
            String response = restTemplate.getForObject(url, String.class);
            return ResponseEntity.accepted().body(response);
        } catch (Exception e) {
            return ResponseEntity.internalServerError()
                    .body(Map.of("error", e.getMessage()).toString());
        }
    }
}
