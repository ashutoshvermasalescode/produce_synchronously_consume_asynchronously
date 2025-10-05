package com.example.producer_sync.controller;

import com.example.producer_sync.pojo.Student;
import com.example.producer_sync.service.KafkaService;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

@RestController
@RequestMapping("/student")
@RequiredArgsConstructor
public final class StudentController {
    private final KafkaService service;

    @PostMapping("/produce")
    public ResponseEntity<Map<String, String>> produce(@RequestBody Student student) {
        return ResponseEntity.ok(service.produce(student));
    }
}
