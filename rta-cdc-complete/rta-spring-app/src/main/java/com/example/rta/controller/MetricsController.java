package com.example.rta.controller;

import com.example.rta.entity.MetricEntity;
import com.example.rta.repository.MetricRepository;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@RestController
@RequestMapping("/api/metrics")
public class MetricsController {
    private final MetricRepository repo;
    public MetricsController(MetricRepository repo){this.repo=repo;}

    @GetMapping("/region")
    public List<MetricEntity> byRegion(@RequestParam(required=false) String region){
        if(region==null) return repo.findAll();
        return repo.findAll().stream().filter(m->region.equals(m.getRegion())).toList();
    }
}
