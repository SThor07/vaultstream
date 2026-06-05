package com.vaultstream.apigateway.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.Instant;

// @NoArgsConstructor + @AllArgsConstructor are required for Jackson deserialization when @Builder is present
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class PaymentResponse {

    private String transactionId;
    private String status;
    private String merchantId;
    private BigDecimal amount;
    private Instant timestamp;
}
