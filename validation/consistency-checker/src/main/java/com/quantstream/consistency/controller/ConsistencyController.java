package com.quantstream.consistency.controller;

import com.quantstream.consistency.service.DataLossDetectionService;
import com.quantstream.consistency.service.DuplicateDetectionService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/validation")
public class ConsistencyController {

    private final DuplicateDetectionService duplicateService;
    private final DataLossDetectionService lossService;

    public ConsistencyController(DuplicateDetectionService duplicateService,
                                 DataLossDetectionService lossService) {
        this.duplicateService = duplicateService;
        this.lossService = lossService;
    }

    @GetMapping("/duplicates")
    public Map<String, Object> getDuplicates() {
        List<DuplicateDetectionService.DuplicateRecord> duplicates = duplicateService.getLatestDuplicates();
        return Map.of(
                "count", duplicates.size(),
                "totalExtraRecords", duplicates.stream().mapToInt(d -> d.count() - 1).sum(),
                "duplicates", duplicates
        );
    }

    @GetMapping("/loss")
    public Object getDataLoss() {
        DataLossDetectionService.LossReport report = lossService.getLatestReport();
        if (report == null) {
            return Map.of("status", "NOT_YET_CHECKED", "message", "Waiting for first check cycle");
        }
        return report;
    }
}
