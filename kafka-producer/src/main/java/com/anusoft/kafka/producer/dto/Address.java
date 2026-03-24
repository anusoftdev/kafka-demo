package com.anusoft.kafka.producer.dto;

public record Address(
        String city,
        String state,
        String pincode,
        String country
) {}
