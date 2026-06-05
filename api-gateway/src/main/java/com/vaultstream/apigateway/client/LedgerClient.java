package com.vaultstream.apigateway.client;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.vaultstream.apigateway.dto.PaymentRequest;
import com.vaultstream.apigateway.dto.PaymentResponse;
import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import io.github.resilience4j.retry.annotation.Retry;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.MediaType;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

@Slf4j
@Component
public class LedgerClient {

    private static final String FALLBACK_TOPIC = "payment.fallback";

    private final RestClient restClient;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;

    public LedgerClient(
            @Value("${ledger.url:http://localhost:8081}") String ledgerUrl,
            RestClient.Builder restClientBuilder,
            KafkaTemplate<String, String> kafkaTemplate,
            ObjectMapper objectMapper) {
        this.restClient   = restClientBuilder.baseUrl(ledgerUrl).build();
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper  = objectMapper;
    }

    @CircuitBreaker(name = "ledger", fallbackMethod = "ledgerFallback")
    @Retry(name = "ledger")
    public PaymentResponse submitToLedger(PaymentRequest request) {
        try {
            PaymentResponse response = restClient.post()
                    .uri("/internal/payments")
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(request)
                    .retrieve()
                    .body(PaymentResponse.class);
            log.info("Ledger accepted payment for idempotencyKey={}", request.getIdempotencyKey());
            return response;
        } catch (Exception e) {
            throw new LedgerUnavailableException("Ledger call failed: " + e.getMessage(), e);
        }
    }

    public PaymentResponse ledgerFallback(PaymentRequest request, Exception ex) {
        log.warn("Circuit open — payment queued to fallback topic: {}", ex.getMessage());
        try {
            String payload = objectMapper.writeValueAsString(request);
            kafkaTemplate.send(FALLBACK_TOPIC, request.getIdempotencyKey(), payload);
        } catch (JsonProcessingException e) {
            log.error("Failed to serialize payment for fallback topic: {}", e.getMessage());
        }
        return PaymentResponse.builder()
                .status("QUEUED_FALLBACK")
                .merchantId(request.getMerchantId())
                .amount(request.getAmount())
                .build();
    }
}
