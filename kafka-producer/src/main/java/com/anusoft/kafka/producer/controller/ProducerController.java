package com.anusoft.kafka.producer.controller;

import com.anusoft.kafka.producer.dto.*;
import com.anusoft.kafka.producer.service.ProducerService;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/kafka")
public class ProducerController {

    private final ProducerService producerService;

    public ProducerController(ProducerService producerService) {
        this.producerService = producerService;
    }

    @GetMapping("/send")
    public String send(@RequestParam String msg) {
        producerService.sendTextMessage(msg);
        return "Message sent!";
    }

    @GetMapping("/orders")
    public String sendOrder() {

        OrderEvent event = new OrderEvent(
                UUID.randomUUID().toString(),
                "customer-001",
                OrderStatus.CREATED,
                new PaymentDetails("pay-1", "UPI", 2500, "INR"),
                List.of(
                        new OrderItem("p1", "Laptop", 1, 2000),
                        new OrderItem("p2", "Mouse", 1, 500)
                ),
                new Address("Delhi", "Delhi", "110001", "India"),
                System.currentTimeMillis()
        );

        producerService.sendOrderEvent(event);

        return "Order sent";
    }
}
