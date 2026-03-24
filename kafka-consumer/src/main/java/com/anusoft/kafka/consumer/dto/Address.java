package com.anusoft.kafka.consumer.dto;

public record Address(
        String city,
        String state,
        String pincode,
        String country
) {}
