package com.vaultstream.apigateway.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.vaultstream.apigateway.dto.PaymentRequest;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Slf4j
@Service
@RequiredArgsConstructor
public class KafkaProducerService {

    private static final String TOPIC = "payment.submitted";

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;

    public void publishPayment(PaymentRequest request) {
        String payload;
        try {
            payload = objectMapper.writeValueAsString(request);
        } catch (JsonProcessingException e) {
            log.error("Failed to serialize PaymentRequest for key {}: {}",
                    request.getIdempotencyKey(), e.getMessage());
            return;
        }

        kafkaTemplate.send(TOPIC, request.getIdempotencyKey(), payload)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("Failed to publish payment {} to {}: {}",
                                request.getIdempotencyKey(), TOPIC, ex.getMessage());
                    } else {
                        log.info("Published payment {} → {} partition={} offset={}",
                                request.getIdempotencyKey(), TOPIC,
                                result.getRecordMetadata().partition(),
                                result.getRecordMetadata().offset());
                    }
                });
    }
}
