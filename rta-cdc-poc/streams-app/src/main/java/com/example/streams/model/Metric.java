package com.example.streams.model;

public class Metric {
    private long total_orders;
    private double total_revenue;
    private double avg_order_value;
    private String region;
    private String window_start;
    private String window_end;

    public Metric() {}

    public Metric(long total_orders, double total_revenue) {
        this.total_orders = total_orders;
        this.total_revenue = total_revenue;
        this.avg_order_value = total_orders == 0 ? 0.0 : total_revenue / total_orders;
    }

    public long getTotal_orders() { return total_orders; }
    public void setTotal_orders(long total_orders) { this.total_orders = total_orders; }
    public double getTotal_revenue() { return total_revenue; }
    public void setTotal_revenue(double total_revenue) { this.total_revenue = total_revenue; }
    public double getAvg_order_value() { return avg_order_value; }
    public void setAvg_order_value(double avg_order_value) { this.avg_order_value = avg_order_value; }
    public String getRegion() { return region; }
    public void setRegion(String region) { this.region = region; }
    public String getWindow_start() { return window_start; }
    public void setWindow_start(String window_start) { this.window_start = window_start; }
    public String getWindow_end() { return window_end; }
    public void setWindow_end(String window_end) { this.window_end = window_end; }
}
