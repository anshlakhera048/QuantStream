package com.quantstream.quality.controller;

import com.quantstream.quality.service.DriftDetectionService;
import com.quantstream.quality.service.FeatureSanityService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

@RestController
public class QualityController {

    private final FeatureSanityService sanityService;
    private final DriftDetectionService driftService;

    public QualityController(FeatureSanityService sanityService, DriftDetectionService driftService) {
        this.sanityService = sanityService;
        this.driftService = driftService;
    }

    @GetMapping("/quality/anomalies")
    public Map<String, Object> getAnomalies() {
        var sanityAnomalies = sanityService.getRecentAnomalies();
        var driftEvents = driftService.getDriftEvents();
        return Map.of(
                "sanityAnomalies", sanityAnomalies,
                "sanityCount", sanityAnomalies.size(),
                "driftEvents", driftEvents,
                "driftCount", driftEvents.size()
        );
    }

    @GetMapping("/quality/sanity")
    public Map<String, Object> getSanityAnomalies() {
        var anomalies = sanityService.getRecentAnomalies();
        return Map.of("count", anomalies.size(), "anomalies", anomalies);
    }

    @GetMapping("/quality/drift")
    public Map<String, Object> getDriftEvents() {
        var events = driftService.getDriftEvents();
        return Map.of("count", events.size(), "events", events);
    }
}
