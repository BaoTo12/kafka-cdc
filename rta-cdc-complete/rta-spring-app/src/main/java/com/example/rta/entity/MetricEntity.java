package com.example.rta.entity;

import jakarta.persistence.*;
import java.time.OffsetDateTime;

@Entity
@Table(name = "order_metrics_snapshot", uniqueConstraints = @UniqueConstraint(columnNames = {"window_start","window_end","region"}))
public class MetricEntity {
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;
    @Column(name = "window_start")
    private OffsetDateTime windowStart;
    @Column(name = "window_end")
    private OffsetDateTime windowEnd;
    private String region;
    private Long totalOrders;
    private Double totalRevenue;
    private Double avgOrderValue;
    private OffsetDateTime generatedAt;
    public MetricEntity() {}
    public Long getId(){return id;}
    public OffsetDateTime getWindowStart(){return windowStart;}
    public void setWindowStart(OffsetDateTime w){this.windowStart=w;}
    public OffsetDateTime getWindowEnd(){return windowEnd;}
    public void setWindowEnd(OffsetDateTime w){this.windowEnd=w;}
    public String getRegion(){return region;} public void setRegion(String r){this.region=r;}
    public Long getTotalOrders(){return totalOrders;} public void setTotalOrders(Long v){this.totalOrders=v;}
    public Double getTotalRevenue(){return totalRevenue;} public void setTotalRevenue(Double v){this.totalRevenue=v;}
    public Double getAvgOrderValue(){return avgOrderValue;} public void setAvgOrderValue(Double v){this.avgOrderValue=v;}
    public OffsetDateTime getGeneratedAt(){return generatedAt;} public void setGeneratedAt(OffsetDateTime g){this.generatedAt=g;}
}
