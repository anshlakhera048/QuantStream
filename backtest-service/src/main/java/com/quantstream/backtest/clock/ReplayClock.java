package com.quantstream.backtest.clock;

/**
 * Controllable clock abstraction for deterministic replay.
 * Controls emission timing based on event-time deltas and the configured mode.
 */
public class ReplayClock {

    public enum Mode {
        REALTIME,
        ACCELERATED,
        MAX_THROUGHPUT
    }

    private volatile Mode mode;
    private volatile double speedFactor;
    private volatile boolean paused;
    private final Object pauseLock = new Object();

    public ReplayClock(Mode mode, double speedFactor) {
        this.mode = mode;
        this.speedFactor = Math.max(0.01, speedFactor);
        this.paused = false;
    }

    /**
     * Sleeps the appropriate amount of time based on the inter-event delta and mode.
     * Preserves original event_time semantics — only controls emission pacing.
     */
    public void waitForNext(long eventTimeDeltaMs) throws InterruptedException {
        // Block if paused
        synchronized (pauseLock) {
            while (paused) {
                pauseLock.wait();
            }
        }

        switch (mode) {
            case REALTIME -> {
                if (eventTimeDeltaMs > 0) {
                    Thread.sleep(Math.min(eventTimeDeltaMs, 60_000));
                }
            }
            case ACCELERATED -> {
                if (eventTimeDeltaMs > 0 && speedFactor > 0) {
                    long sleepMs = (long) (eventTimeDeltaMs / speedFactor);
                    if (sleepMs > 0 && sleepMs < 60_000) {
                        Thread.sleep(sleepMs);
                    }
                }
            }
            case MAX_THROUGHPUT -> {
                // No delay — emit as fast as possible
            }
        }
    }

    public void pause() {
        this.paused = true;
    }

    public void resume() {
        synchronized (pauseLock) {
            this.paused = false;
            pauseLock.notifyAll();
        }
    }

    public boolean isPaused() {
        return paused;
    }

    public Mode getMode() {
        return mode;
    }

    public void setMode(Mode mode) {
        this.mode = mode;
    }

    public double getSpeedFactor() {
        return speedFactor;
    }

    public void setSpeedFactor(double speedFactor) {
        this.speedFactor = Math.max(0.01, speedFactor);
    }
}
