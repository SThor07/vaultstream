package com.vaultstream.apigateway.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.vaultstream.apigateway.dto.PaymentResponse;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class IdempotencyServiceTest {

    @Mock
    private StringRedisTemplate redisTemplate;

    @Mock
    private ValueOperations<String, String> valueOps;

    private ObjectMapper objectMapper;
    private IdempotencyService idempotencyService;

    @BeforeEach
    void setUp() {
        objectMapper = new ObjectMapper()
                .registerModule(new JavaTimeModule())
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        when(redisTemplate.opsForValue()).thenReturn(valueOps);
        idempotencyService = new IdempotencyService(redisTemplate, objectMapper);
    }

    @Test
    void checkDuplicate_existingKey_returnsCachedResponse() throws Exception {
        PaymentResponse expected = PaymentResponse.builder()
                .transactionId("tx-123")
                .status("PENDING")
                .merchantId("merchant-1")
                .amount(new BigDecimal("100.00"))
                .timestamp(Instant.parse("2025-01-01T00:00:00Z"))
                .build();

        when(valueOps.get("idempotency:key-abc"))
                .thenReturn(objectMapper.writeValueAsString(expected));

        Optional<PaymentResponse> result = idempotencyService.checkDuplicate("key-abc");

        assertThat(result).isPresent();
        assertThat(result.get().getTransactionId()).isEqualTo("tx-123");
        assertThat(result.get().getStatus()).isEqualTo("PENDING");
        assertThat(result.get().getMerchantId()).isEqualTo("merchant-1");
    }

    @Test
    void checkDuplicate_newKey_returnsEmptyOptional() {
        when(valueOps.get("idempotency:key-new")).thenReturn(null);

        Optional<PaymentResponse> result = idempotencyService.checkDuplicate("key-new");

        assertThat(result).isEmpty();
    }

    @Test
    void store_savesWithCorrectRedisKeyAndTtl() throws Exception {
        PaymentResponse response = PaymentResponse.builder()
                .transactionId("tx-456")
                .status("PENDING")
                .merchantId("merchant-2")
                .amount(new BigDecimal("250.00"))
                .timestamp(Instant.parse("2025-06-01T12:00:00Z"))
                .build();

        idempotencyService.store("key-xyz", response);

        ArgumentCaptor<String> keyCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<String> valueCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Duration> ttlCaptor = ArgumentCaptor.forClass(Duration.class);

        verify(valueOps).set(keyCaptor.capture(), valueCaptor.capture(), ttlCaptor.capture());

        assertThat(keyCaptor.getValue()).isEqualTo("idempotency:key-xyz");
        assertThat(ttlCaptor.getValue()).isEqualTo(Duration.ofHours(24));

        PaymentResponse deserialized = objectMapper.readValue(valueCaptor.getValue(), PaymentResponse.class);
        assertThat(deserialized.getTransactionId()).isEqualTo("tx-456");
        assertThat(deserialized.getMerchantId()).isEqualTo("merchant-2");
    }
}
