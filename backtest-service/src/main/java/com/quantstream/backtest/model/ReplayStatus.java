package com.quantstream.backtest.model;

public class ReplayStatus {

    public enum State { IDLE, RUNNING, PAUSED, COMPLETED, FAILED }

    private String jobId;
    private State state;
    private String symbol;
    private long startTime;
    private long endTime;
    private double speed;
    private long eventsProduced;
    private long elapsedMs;
    private String error;

    public ReplayStatus() { this.state = State.IDLE; }

    public String getJobId() { return jobId; }
    public void setJobId(String jobId) { this.jobId = jobId; }
    public State getState() { return state; }
    public void setState(State state) { this.state = state; }
    public String getSymbol() { return symbol; }
    public void setSymbol(String symbol) { this.symbol = symbol; }
    public long getStartTime() { return startTime; }
    public void setStartTime(long startTime) { this.startTime = startTime; }
    public long getEndTime() { return endTime; }
    public void setEndTime(long endTime) { this.endTime = endTime; }
    public double getSpeed() { return speed; }
    public void setSpeed(double speed) { this.speed = speed; }
    public long getEventsProduced() { return eventsProduced; }
    public void setEventsProduced(long eventsProduced) { this.eventsProduced = eventsProduced; }
    public long getElapsedMs() { return elapsedMs; }
    public void setElapsedMs(long elapsedMs) { this.elapsedMs = elapsedMs; }
    public String getError() { return error; }
    public void setError(String error) { this.error = error; }
}
