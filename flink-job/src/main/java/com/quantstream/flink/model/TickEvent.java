package com.quantstream.flink.model;

import java.io.Serializable;

public class TickEvent implements Serializable {

    private String symbol;
    private double price;
    private double quantity;
    private long eventTime;
    private long ingestionTimestamp;

    public TickEvent() {}

    public TickEvent(String symbol, double price, double quantity, long eventTime) {
        this(symbol, price, quantity, eventTime, 0L);
    }

    public TickEvent(String symbol, double price, double quantity, long eventTime, long ingestionTimestamp) {
        this.symbol = symbol;
        this.price = price;
        this.quantity = quantity;
        this.eventTime = eventTime;
        this.ingestionTimestamp = ingestionTimestamp;
    }

    public String getSymbol() { return symbol; }
    public void setSymbol(String symbol) { this.symbol = symbol; }
    public double getPrice() { return price; }
    public void setPrice(double price) { this.price = price; }
    public double getQuantity() { return quantity; }
    public void setQuantity(double quantity) { this.quantity = quantity; }
    public long getEventTime() { return eventTime; }
    public void setEventTime(long eventTime) { this.eventTime = eventTime; }
    public long getIngestionTimestamp() { return ingestionTimestamp; }
    public void setIngestionTimestamp(long ingestionTimestamp) { this.ingestionTimestamp = ingestionTimestamp; }
}
