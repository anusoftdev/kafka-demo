package com.anusoft.kafka.consumer.service;

import com.anusoft.kafka.consumer.dto.OrderEvent;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Service;

@Service
public class ConsumerService {

    private static final Logger log = LoggerFactory.getLogger(ConsumerService.class);

    private static final String MESSAGES_TOPIC = "messages-topic";
    private static final String ORDERS_TOPIC = "orders-topic";

    @KafkaListener(
            topics = MESSAGES_TOPIC,
            groupId = "${spring.kafka.consumer.group-id:orders-cg}",
            concurrency = "3"
    )
    public void consume(ConsumerRecord<String, String> record,Acknowledgment ack) {
        log.info("Received Message: {} | Topic: {} | Partition: {} | Offset: {}",
                record.value(),
                record.topic(),
                record.partition(),
                record.offset());

        try {
            // Your business logic here
            System.out.println("Message Received: " + record.value());
            ack.acknowledge();
            log.info("Message processed successfully. offset={}", record.offset());

        } catch (Exception e) {
            log.error("Error processing record from partition {} at offset {}",
                    record.partition(), record.offset(), e);
            // In production, consider using a SeekToCurrentErrorHandler or DLQ
        }
    }

    @KafkaListener(topics = ORDERS_TOPIC,
            containerFactory = "orderKafkaListenerFactory")
    public void consumeOrder(ConsumerRecord<String, OrderEvent> record, Acknowledgment ack) {
        log.info("Received OrderEvent: {} | Topic: {} | Partition: {} | Offset: {}",
                record.value(),
                record.topic(),
                record.partition(),
                record.offset());

        try {
            log.info("Received orderId={}, amount={}",
                    record.value().orderId(),
                    record.value().payment().amount());
            // Your business logic here
            System.out.println("OrderEvent Received: " + record.value());
            ack.acknowledge();
            log.info("OrderEvent processed successfully. offset={}", record.offset());

        } catch (Exception e) {
            log.error("Processing failed orderId={}", record.value().orderId(), e);
            throw e; // triggers retry + DLQ
            // In production, consider using a SeekToCurrentErrorHandler or DLQ
        }

    }
}