package com.pay.paymentgateway.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.pay.paymentgateway.dto.ProviderResponse;
import com.pay.paymentgateway.entity.Payment;
import com.pay.paymentgateway.entity.PaymentStatus;
import com.pay.paymentgateway.repository.PaymentRepository;
import com.pay.paymentgateway.service.PaymentRoutingService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import java.time.Duration;

@Service
public class PaymentConsumer {
    private static final Logger log = LoggerFactory.getLogger(PaymentConsumer.class);

    private final PaymentRepository paymentRepository;
    private final RedisTemplate<String, String> redisTemplate;
    private final ObjectMapper objectMapper;
    private final PaymentRoutingService paymentRoutingService;

    public PaymentConsumer(PaymentRepository paymentRepository,
                           RedisTemplate<String, String> redisTemplate,
                           ObjectMapper objectMapper,
                           PaymentRoutingService paymentRoutingService) {
        this.paymentRepository = paymentRepository;
        this.redisTemplate = redisTemplate;
        this.objectMapper = objectMapper;
        this.paymentRoutingService = paymentRoutingService;
    }

    /**
     * Triggered automatically by Spring Kafka whenever a new message lands on the "payments" topic
     * No one calls this directly. This message can arrive from two places:
     * 1. PaymentService (old direct path, now unused [without scheduling])
     * 2. OutboxPoller (current path, reads PENDING rows from outbox_event and publish them here)
     * This method does not care which one sent it.
     * *
     * Flow:
     * deserialized JSON -> Payment, run it through the circuit breaker
     * (PaymentRoutingService), then persist the final APPROVAL/DECLINED STATUS to Postgres and Redis
     */
    @KafkaListener(topics = "payments", groupId = "payment-group")
    public void receivePayment(String message) throws Exception {
        log.info("[KAFKA] Received raw message: {}", message);
        Payment incoming = objectMapper.readValue(message, Payment.class);
        String txnId = incoming.getTransactionId();

        // 1. The database is the source of truth, not the message
        Payment payment = paymentRepository.findByTransactionId(txnId)
                .orElseThrow(() -> new IllegalStateException("No payment row found for " + txnId));

        // 2. Idempotency: if an earlier delivery already finished this payment, do nothing
        if (payment.getStatus() == PaymentStatus.APPROVED || payment.getStatus() == PaymentStatus.DECLINED) {
            log.info("[KAFKA] Duplicate delivery for {} (already {}). Skipping.", txnId, payment.getStatus());
            return;
        }

        // 3. Charge through the circuit breaker
        ProviderResponse response = paymentRoutingService.processWithCircuitBreaker(payment);
        PaymentStatus finalStatus = response.success() ? PaymentStatus.APPROVED : PaymentStatus.DECLINED;

        // 4. Record the result
        payment.setStatus(finalStatus);
        paymentRepository.save(payment);
        redisTemplate.opsForValue().set(txnId, finalStatus.name(), Duration.ofHours(24));

        log.info("[DB] Transaction {} completed via {} with status: {}",
                txnId, response.providerName(), finalStatus);
    }
}
