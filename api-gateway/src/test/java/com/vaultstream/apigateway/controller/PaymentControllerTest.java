package com.vaultstream.apigateway.controller;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.vaultstream.apigateway.client.LedgerClient;
import com.vaultstream.apigateway.dto.PaymentRequest;
import com.vaultstream.apigateway.dto.PaymentResponse;
import com.vaultstream.apigateway.service.IdempotencyService;
import com.vaultstream.apigateway.service.KafkaProducerService;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(PaymentController.class)
class PaymentControllerTest {

    @Autowired private MockMvc mockMvc;
    @Autowired private ObjectMapper objectMapper;

    @MockBean private IdempotencyService   idempotencyService;
    @MockBean private LedgerClient         ledgerClient;
    @MockBean private KafkaProducerService kafkaProducerService;

    @MockBean(name = "submittedSuccessCounter")  private Counter submittedSuccessCounter;
    @MockBean(name = "submittedFallbackCounter") private Counter submittedFallbackCounter;
    @MockBean(name = "duplicateCounter")         private Counter duplicateCounter;
    @MockBean(name = "paymentsLatencyTimer")     private Timer   paymentsLatencyTimer;

    // ── helpers ──────────────────────────────────────────────────────────────

    private static PaymentRequest validRequest(String idempotencyKey) {
        return PaymentRequest.builder()
                .merchantId("merchant-1")
                .amount(new BigDecimal("99.99"))
                .currency("USD")
                .idempotencyKey(idempotencyKey)
                .build();
    }

    // ── Tests ─────────────────────────────────────────────────────────────────

    @Test
    void newPayment_incrementsSubmittedCounterAndRecordsTimer() throws Exception {
        PaymentRequest request = validRequest("idem-new-1");

        when(idempotencyService.checkDuplicate("idem-new-1")).thenReturn(Optional.empty());
        when(ledgerClient.submitToLedger(any(PaymentRequest.class)))
                .thenReturn(PaymentResponse.builder().status("PENDING").build());

        mockMvc.perform(post("/api/v1/payments")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(request)))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.transactionId").isNotEmpty())
                .andExpect(jsonPath("$.status").value("PENDING"));

        verify(submittedSuccessCounter).increment();
        verify(paymentsLatencyTimer).record(anyLong(), eq(TimeUnit.NANOSECONDS));
        verify(duplicateCounter, never()).increment();
        verify(submittedFallbackCounter, never()).increment();
    }

    @Test
    void duplicatePayment_incrementsDuplicateCounterOnly() throws Exception {
        PaymentRequest request = validRequest("idem-dup-1");
        PaymentResponse cached = PaymentResponse.builder()
                .transactionId("txn-cached")
                .status("PENDING")
                .merchantId("merchant-1")
                .amount(new BigDecimal("99.99"))
                .timestamp(Instant.EPOCH)
                .build();

        when(idempotencyService.checkDuplicate("idem-dup-1")).thenReturn(Optional.of(cached));

        mockMvc.perform(post("/api/v1/payments")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(request)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.transactionId").value("txn-cached"))
                .andExpect(jsonPath("$.status").value("PENDING"));

        verify(duplicateCounter).increment();
        verify(submittedSuccessCounter, never()).increment();
        verify(submittedFallbackCounter, never()).increment();
        verify(paymentsLatencyTimer, never()).record(anyLong(), any(TimeUnit.class));
    }
}
