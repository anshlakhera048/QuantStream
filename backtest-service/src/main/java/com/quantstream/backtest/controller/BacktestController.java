package com.quantstream.backtest.controller;

import com.quantstream.backtest.clock.ReplayClock;
import com.quantstream.backtest.config.BacktestConfig;
import com.quantstream.backtest.model.ReplayStatus;
import com.quantstream.backtest.service.ReplayService;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

@RestController
public class BacktestController {

    private final ReplayService replayService;
    private final BacktestConfig config;

    public BacktestController(ReplayService replayService, BacktestConfig config) {
        this.replayService = replayService;
        this.config = config;
    }

    /**
     * Start a replay/backtest job.
     * 
     * GET /backtest/run?symbol=BTCUSDT&start=...&end=...&speed=10&mode=ACCELERATED
     */
    @GetMapping("/backtest/run")
    public ResponseEntity<ReplayStatus> runBacktest(
            @RequestParam String symbol,
            @RequestParam long start,
            @RequestParam long end,
            @RequestParam(defaultValue = "1.0") double speed,
            @RequestParam(defaultValue = "ACCELERATED") ReplayClock.Mode mode) {

        if (start >= end) {
            return ResponseEntity.badRequest().build();
        }

        double effectiveSpeed = Math.min(speed, config.getReplay().getMaxSpeed());

        String jobId = replayService.createJob();
        replayService.startReplay(jobId, symbol, start, end, effectiveSpeed, mode);

        ReplayStatus status = new ReplayStatus();
        status.setJobId(jobId);
        status.setState(ReplayStatus.State.RUNNING);
        status.setSymbol(symbol);
        status.setStartTime(start);
        status.setEndTime(end);
        status.setSpeed(effectiveSpeed);

        return ResponseEntity.accepted().body(status);
    }

    /**
     * Start replay via POST with full control.
     */
    @PostMapping("/replay/start")
    public ResponseEntity<ReplayStatus> startReplay(@RequestBody ReplayStartRequest request) {
        if (request.startTime() >= request.endTime()) {
            return ResponseEntity.badRequest().build();
        }

        double effectiveSpeed = Math.min(request.speed(), config.getReplay().getMaxSpeed());
        ReplayClock.Mode clockMode = request.mode() != null ? request.mode() : ReplayClock.Mode.ACCELERATED;

        String jobId = replayService.createJob();
        replayService.startReplay(jobId, request.symbol(), request.startTime(),
                request.endTime(), effectiveSpeed, clockMode);

        ReplayStatus status = new ReplayStatus();
        status.setJobId(jobId);
        status.setState(ReplayStatus.State.RUNNING);
        status.setSymbol(request.symbol());
        status.setStartTime(request.startTime());
        status.setEndTime(request.endTime());
        status.setSpeed(effectiveSpeed);

        return ResponseEntity.accepted().body(status);
    }

    /**
     * Pause a running replay job.
     */
    @PostMapping("/replay/pause")
    public ResponseEntity<Void> pauseReplay(@RequestParam String jobId) {
        ReplayStatus status = replayService.getStatus(jobId);
        if (status == null) {
            return ResponseEntity.notFound().build();
        }
        replayService.pauseJob(jobId);
        return ResponseEntity.ok().build();
    }

    /**
     * Resume a paused replay job.
     */
    @PostMapping("/replay/resume")
    public ResponseEntity<Void> resumeReplay(@RequestParam String jobId) {
        ReplayStatus status = replayService.getStatus(jobId);
        if (status == null) {
            return ResponseEntity.notFound().build();
        }
        replayService.resumeJob(jobId);
        return ResponseEntity.ok().build();
    }

    /**
     * Stop a running/paused replay job.
     */
    @PostMapping("/replay/stop")
    public ResponseEntity<Void> stopReplay(@RequestParam String jobId) {
        ReplayStatus status = replayService.getStatus(jobId);
        if (status == null) {
            return ResponseEntity.notFound().build();
        }
        replayService.stopJob(jobId);
        return ResponseEntity.ok().build();
    }

    /**
     * Get status of a replay job.
     */
    @GetMapping("/backtest/status/{jobId}")
    public ResponseEntity<ReplayStatus> getStatus(@PathVariable String jobId) {
        ReplayStatus status = replayService.getStatus(jobId);
        if (status == null) {
            return ResponseEntity.notFound().build();
        }
        return ResponseEntity.ok(status);
    }

    /**
     * List all replay jobs.
     */
    @GetMapping("/backtest/jobs")
    public ResponseEntity<Map<String, ReplayStatus>> listJobs() {
        return ResponseEntity.ok(replayService.getAllJobs());
    }

    public record ReplayStartRequest(
            String symbol,
            long startTime,
            long endTime,
            double speed,
            ReplayClock.Mode mode
    ) {}
}
