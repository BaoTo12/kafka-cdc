package com.example.streams.model;

public class EnrichedOrder {
    private String id;
    private String user_id;
    private double amount;
    private String region;
    private String created_at;

    public EnrichedOrder() {}

    public EnrichedOrder(String id, String user_id, double amount, String region, String created_at) {
        this.id = id;
        this.user_id = user_id;
        this.amount = amount;
        this.region = region;
        this.created_at = created_at;
    }

    public String getId() { return id; }
    public String getUser_id() { return user_id; }
    public double getAmount() { return amount; }
    public String getRegion() { return region; }
    public String getCreated_at() { return created_at; }
}
