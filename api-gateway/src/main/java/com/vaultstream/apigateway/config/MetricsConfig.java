package com.vaultstream.apigateway.config;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class MetricsConfig {

    @Bean("submittedSuccessCounter")
    public Counter submittedSuccessCounter(MeterRegistry registry) {
        return Counter.builder("vaultstream.payments.submitted")
                .tag("status", "success")
                .description("Payments successfully forwarded to the ledger node")
                .register(registry);
    }

    @Bean("submittedFallbackCounter")
    public Counter submittedFallbackCounter(MeterRegistry registry) {
        return Counter.builder("vaultstream.payments.submitted")
                .tag("status", "fallback")
                .description("Payments queued to fallback Kafka topic when circuit is open")
                .register(registry);
    }

    @Bean("duplicateCounter")
    public Counter duplicateCounter(MeterRegistry registry) {
        return Counter.builder("vaultstream.payments.duplicate")
                .description("Idempotency cache hits — duplicate requests returned without processing")
                .register(registry);
    }

    @Bean("paymentsLatencyTimer")
    public Timer paymentsLatencyTimer(MeterRegistry registry) {
        return Timer.builder("vaultstream.payments.latency")
                .description("End-to-end latency from request received to ledger submission")
                .register(registry);
    }
}
