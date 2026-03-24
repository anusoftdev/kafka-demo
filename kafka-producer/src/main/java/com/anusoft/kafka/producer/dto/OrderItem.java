package com.anusoft.kafka.producer.dto;

public record OrderItem(
        String productId,
        String productName,
        int quantity,
        double price
) {}
