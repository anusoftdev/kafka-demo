package com.anusoft.kafka.consumer.dto;

import java.util.List;

public record OrderEvent(
        String orderId,
        String customerId,
        OrderStatus status,
        PaymentDetails payment,
        List<OrderItem> items,
        Address shippingAddress,
        long createdAt
) {}
