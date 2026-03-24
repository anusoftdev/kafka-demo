package com.anusoft.kafka.consumer.dto;

public record OrderItem(
        String productId,
        String productName,
        int quantity,
        double price
) {}
