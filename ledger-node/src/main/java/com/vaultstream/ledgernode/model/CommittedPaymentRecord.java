package com.vaultstream.ledgernode.model;

import java.math.BigDecimal;

public record CommittedPaymentRecord(
        String transactionId,
        String merchantId,
        BigDecimal amount,
        String currency,
        String idempotencyKey
) {}
