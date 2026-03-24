package com.anusoft.kafka.producer.dto;

public record PaymentDetails(
        String paymentId,
        String method,
        double amount,
        String currency
) {}
