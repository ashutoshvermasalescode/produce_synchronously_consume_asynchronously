package com.example.consumer_async.pojo;

import lombok.Data;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonIgnoreProperties;

@Data
@JsonIgnoreProperties(ignoreUnknown = true)
public final class Student {
    private Integer id;
    private String name;
    private Integer math;
    private Integer english;
}
