package com.vaultstream.ledgernode.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.vaultstream.ledgernode.model.CommittedPaymentRecord;
import com.vaultstream.ledgernode.model.Payment;
import com.vaultstream.ledgernode.repository.PaymentRepository;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class PaymentPersistenceServiceTest {

    @Mock private PaymentRepository   paymentRepository;
    @Mock private StringRedisTemplate redisTemplate;
    @Mock private ObjectMapper        objectMapper;

    @SuppressWarnings("unchecked")
    @Mock private ValueOperations<String, String> valueOps;

    @InjectMocks private PaymentPersistenceService service;

    // ── commitPayment ────────────────────────────────────────────────────────

    @Test
    void commitPayment_savesEntityAndCachesInRedis() throws JsonProcessingException {
        String paymentJson = "{\"transactionId\":\"txn-123\"}";
        CommittedPaymentRecord record = new CommittedPaymentRecord(
                "txn-123", "merchant-1", new BigDecimal("100.00"), "USD", "idem-abc");
        Payment savedPayment = Payment.builder()
                .transactionId("txn-123")
                .merchantId("merchant-1")
                .amount(new BigDecimal("100.00"))
                .currency("USD")
                .idempotencyKey("idem-abc")
                .status("COMMITTED")
                .createdAt(Instant.EPOCH)
                .updatedAt(Instant.EPOCH)
                .build();
        String cachedJson = "{\"transactionId\":\"txn-123\",\"status\":\"COMMITTED\"}";

        when(objectMapper.readValue(paymentJson, CommittedPaymentRecord.class)).thenReturn(record);
        when(paymentRepository.save(any(Payment.class))).thenReturn(savedPayment);
        when(objectMapper.writeValueAsString(savedPayment)).thenReturn(cachedJson);
        when(redisTemplate.opsForValue()).thenReturn(valueOps);

        service.commitPayment(paymentJson);

        verify(paymentRepository).save(argThat(p ->
                "txn-123".equals(p.getTransactionId()) &&
                "COMMITTED".equals(p.getStatus()) &&
                "merchant-1".equals(p.getMerchantId())));
        verify(valueOps).set(
                eq("payment:txn-123"),
                eq(cachedJson),
                eq(PaymentPersistenceService.CACHE_TTL));
    }

    // ── findPayment — cache hit ──────────────────────────────────────────────

    @Test
    void findPayment_returnsCachedPaymentOnRedisHit() throws JsonProcessingException {
        String cachedJson = "{\"transactionId\":\"txn-456\",\"status\":\"COMMITTED\"}";
        Payment expected = Payment.builder().transactionId("txn-456").status("COMMITTED").build();

        when(redisTemplate.opsForValue()).thenReturn(valueOps);
        when(valueOps.get("payment:txn-456")).thenReturn(cachedJson);
        when(objectMapper.readValue(cachedJson, Payment.class)).thenReturn(expected);

        Optional<Payment> result = service.findPayment("txn-456");

        assertThat(result).isPresent().contains(expected);
        verify(paymentRepository, never()).findById(anyString());
    }

    // ── findPayment — cache miss ─────────────────────────────────────────────

    @Test
    void findPayment_fallsBackToPostgresOnCacheMissAndRecaches() throws JsonProcessingException {
        Payment dbPayment = Payment.builder()
                .transactionId("txn-789")
                .status("COMMITTED")
                .build();
        String recachedJson = "{\"transactionId\":\"txn-789\",\"status\":\"COMMITTED\"}";

        when(redisTemplate.opsForValue()).thenReturn(valueOps);
        when(valueOps.get("payment:txn-789")).thenReturn(null);
        when(paymentRepository.findById("txn-789")).thenReturn(Optional.of(dbPayment));
        when(objectMapper.writeValueAsString(dbPayment)).thenReturn(recachedJson);

        Optional<Payment> result = service.findPayment("txn-789");

        assertThat(result).isPresent().contains(dbPayment);
        verify(valueOps).set(
                eq("payment:txn-789"),
                eq(recachedJson),
                eq(PaymentPersistenceService.CACHE_TTL));
    }

    // ── markFailed ───────────────────────────────────────────────────────────

    @Test
    void markFailed_updatesStatusAndEvictsFromCache() {
        Payment payment = Payment.builder()
                .transactionId("txn-fail")
                .status("PENDING")
                .build();

        when(paymentRepository.findById("txn-fail")).thenReturn(Optional.of(payment));

        service.markFailed("txn-fail");

        ArgumentCaptor<Payment> captor = ArgumentCaptor.forClass(Payment.class);
        verify(paymentRepository).save(captor.capture());
        assertThat(captor.getValue().getStatus()).isEqualTo("FAILED");
        verify(redisTemplate).delete("payment:txn-fail");
    }
}
