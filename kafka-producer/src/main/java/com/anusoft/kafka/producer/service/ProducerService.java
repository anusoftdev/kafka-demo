package com.anusoft.kafka.producer.service;

import com.anusoft.kafka.producer.dto.OrderEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;
import tools.jackson.databind.ObjectMapper;

import java.util.concurrent.CompletableFuture;

@Service
public class ProducerService {

    private static final Logger log = LoggerFactory.getLogger(ProducerService.class);

    private static final String MESSAGES_TOPIC = "messages-topic";
    private static final String ORDERS_TOPIC = "orders-topic";

    private final KafkaTemplate<String, String> stringKafkaTemplate;
    private final KafkaTemplate<String, OrderEvent> orderKafkaTemplate;

    public ProducerService(KafkaTemplate<String, String> stringKafkaTemplate, KafkaTemplate<String,
            OrderEvent> orderKafkaTemplate) {
        this.stringKafkaTemplate = stringKafkaTemplate;
        this.orderKafkaTemplate = orderKafkaTemplate;
    }


    public void sendTextMessage(String textMessage) {

        CompletableFuture<SendResult<String, String>> future = stringKafkaTemplate.send(MESSAGES_TOPIC, textMessage);

        future.whenComplete((result, ex) -> {
            if (ex == null) {
                log.info("Successfully sent text message to topic {} | Partition: {} | Offset: {}",
                        MESSAGES_TOPIC,
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
            } else {
                log.error("Unable to send text message to topic {} due to: {}", MESSAGES_TOPIC, ex.getMessage(), ex);
                // Optional: Implement retry logic or dead-letter-queue (DLQ) logic here
            }
        });
    }

    public void sendOrderEvent(OrderEvent orderEvent) {
        log.info("Sending order: orderId={}", orderEvent.orderId());

        orderKafkaTemplate.send(ORDERS_TOPIC, orderEvent)
                .whenComplete((res, ex) -> {
                    if (ex != null) {
                        log.error("Failed to send order {}", orderEvent.orderId(), ex);
                    } else {
                        log.info("Order sent. orderId={}, partition={}, offset={}",
                                orderEvent.orderId(),
                                res.getRecordMetadata().partition(),
                                res.getRecordMetadata().offset());
                    }
                });
    }

}
