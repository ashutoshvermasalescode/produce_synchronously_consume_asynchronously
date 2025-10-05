package com.example.producer_sync.service;

import com.example.producer_sync.pojo.Student;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.Map;
import java.util.concurrent.ExecutionException;

@Service
@RequiredArgsConstructor
public final class KafkaService {
    @Value("${my.kafka.topic.name}")
    private String topic;
    private final KafkaTemplate<Integer, Student> kafkaTemplate;

    public Map<String, String> produce(Student student) {
        try {
            SendResult<Integer, Student> result = kafkaTemplate.send(topic, student.getId(), student).get();

            Thread.sleep(3000);

            return Map.of("topic", topic, "partition", String.valueOf(result.getRecordMetadata().partition()));
        } catch (InterruptedException | ExecutionException e) {
            throw new RuntimeException(e);
        }
    }
}
