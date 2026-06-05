package com.vaultstream.apigateway.controller;

import com.vaultstream.apigateway.client.LedgerClient;
import com.vaultstream.apigateway.dto.PaymentRequest;
import com.vaultstream.apigateway.dto.PaymentResponse;
import com.vaultstream.apigateway.service.IdempotencyService;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;
import jakarta.validation.Valid;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

@Slf4j
@RestController
@RequestMapping("/api/v1/payments")
public class PaymentController {

    private final IdempotencyService idempotencyService;
    private final LedgerClient       ledgerClient;
    private final Counter            submittedSuccessCounter;
    private final Counter            submittedFallbackCounter;
    private final Counter            duplicateCounter;
    private final Timer              paymentsLatencyTimer;

    public PaymentController(
            IdempotencyService idempotencyService,
            LedgerClient ledgerClient,
            @Qualifier("submittedSuccessCounter")  Counter submittedSuccessCounter,
            @Qualifier("submittedFallbackCounter") Counter submittedFallbackCounter,
            @Qualifier("duplicateCounter")         Counter duplicateCounter,
            @Qualifier("paymentsLatencyTimer")     Timer   paymentsLatencyTimer) {
        this.idempotencyService       = idempotencyService;
        this.ledgerClient             = ledgerClient;
        this.submittedSuccessCounter  = submittedSuccessCounter;
        this.submittedFallbackCounter = submittedFallbackCounter;
        this.duplicateCounter         = duplicateCounter;
        this.paymentsLatencyTimer     = paymentsLatencyTimer;
    }

    @PostMapping
    public ResponseEntity<PaymentResponse> submitPayment(@Valid @RequestBody PaymentRequest request) {
        // Return cached response immediately for duplicate idempotency keys
        Optional<PaymentResponse> cached = idempotencyService.checkDuplicate(request.getIdempotencyKey());
        if (cached.isPresent()) {
            log.info("Duplicate request for idempotencyKey={}", request.getIdempotencyKey());
            duplicateCounter.increment();
            return ResponseEntity.ok(cached.get());
        }

        long startNs = System.nanoTime();

        String transactionId = UUID.randomUUID().toString();
        PaymentResponse response = PaymentResponse.builder()
                .transactionId(transactionId)
                .status("PENDING")
                .merchantId(request.getMerchantId())
                .amount(request.getAmount())
                .timestamp(Instant.now())
                .build();

        idempotencyService.store(request.getIdempotencyKey(), response);

        // Submit synchronously to the ledger node; falls back to Kafka when circuit is open
        PaymentResponse ledgerResponse = ledgerClient.submitToLedger(request);

        if ("QUEUED_FALLBACK".equals(ledgerResponse.getStatus())) {
            submittedFallbackCounter.increment();
            response = PaymentResponse.builder()
                    .transactionId(response.getTransactionId())
                    .status("QUEUED_FALLBACK")
                    .merchantId(response.getMerchantId())
                    .amount(response.getAmount())
                    .timestamp(response.getTimestamp())
                    .build();
            log.info("Payment {} queued to fallback topic", transactionId);
        } else {
            submittedSuccessCounter.increment();
            log.info("Payment {} accepted by ledger", transactionId);
        }

        paymentsLatencyTimer.record(System.nanoTime() - startNs, TimeUnit.NANOSECONDS);
        return ResponseEntity.status(HttpStatus.ACCEPTED).body(response);
    }
}
