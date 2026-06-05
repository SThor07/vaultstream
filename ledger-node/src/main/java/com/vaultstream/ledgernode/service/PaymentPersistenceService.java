package com.vaultstream.ledgernode.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.vaultstream.ledgernode.model.CommittedPaymentRecord;
import com.vaultstream.ledgernode.model.Payment;
import com.vaultstream.ledgernode.repository.PaymentRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.Optional;

@Slf4j
@Service
@RequiredArgsConstructor
public class PaymentPersistenceService {

    static final String CACHE_PREFIX = "payment:";
    static final Duration CACHE_TTL  = Duration.ofSeconds(30);

    private final PaymentRepository    paymentRepository;
    private final StringRedisTemplate  redisTemplate;
    private final ObjectMapper         objectMapper;

    public void commitPayment(String paymentJson) {
        CommittedPaymentRecord record;
        try {
            record = objectMapper.readValue(paymentJson, CommittedPaymentRecord.class);
        } catch (JsonProcessingException e) {
            log.error("Failed to deserialize paymentJson for commit: {}", e.getMessage(), e);
            return;
        }

        Payment payment = Payment.builder()
                .transactionId(record.transactionId())
                .merchantId(record.merchantId())
                .amount(record.amount())
                .currency(record.currency())
                .idempotencyKey(record.idempotencyKey())
                .status("COMMITTED")
                .build();

        Payment saved = paymentRepository.save(payment);
        log.info("Committed payment {}", saved.getTransactionId());

        cachePayment(saved);
    }

    public Optional<Payment> findPayment(String transactionId) {
        String cacheKey = CACHE_PREFIX + transactionId;
        String cached   = redisTemplate.opsForValue().get(cacheKey);

        if (cached != null) {
            try {
                return Optional.of(objectMapper.readValue(cached, Payment.class));
            } catch (JsonProcessingException e) {
                log.warn("Redis cache deserialization failed for {}: {}", transactionId, e.getMessage());
            }
        }

        Optional<Payment> dbResult = paymentRepository.findById(transactionId);
        dbResult.ifPresent(this::cachePayment);
        return dbResult;
    }

    public void markFailed(String transactionId) {
        paymentRepository.findById(transactionId).ifPresent(payment -> {
            payment.setStatus("FAILED");
            paymentRepository.save(payment);
        });
        redisTemplate.delete(CACHE_PREFIX + transactionId);
        log.info("Marked payment {} as FAILED and evicted from cache", transactionId);
    }

    private void cachePayment(Payment payment) {
        try {
            String json = objectMapper.writeValueAsString(payment);
            redisTemplate.opsForValue().set(CACHE_PREFIX + payment.getTransactionId(), json, CACHE_TTL);
        } catch (JsonProcessingException e) {
            log.warn("Failed to cache payment {}: {}", payment.getTransactionId(), e.getMessage());
        }
    }
}
