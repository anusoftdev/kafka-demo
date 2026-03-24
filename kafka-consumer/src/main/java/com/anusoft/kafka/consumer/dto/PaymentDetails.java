package com.anusoft.kafka.consumer.dto;

public record PaymentDetails(
        String paymentId,
        String method,
        double amount,
        String currency
) {}
