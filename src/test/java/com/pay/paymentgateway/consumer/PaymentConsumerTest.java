package com.pay.paymentgateway.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.pay.paymentgateway.dto.ProviderResponse;
import com.pay.paymentgateway.entity.Payment;
import com.pay.paymentgateway.entity.PaymentStatus;
import com.pay.paymentgateway.repository.PaymentRepository;
import com.pay.paymentgateway.service.PaymentRoutingService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class PaymentConsumerTest {

    private final PaymentRepository paymentRepository = mock(PaymentRepository.class);
    @SuppressWarnings("unchecked")
    private final RedisTemplate<String, String> redisTemplate = mock(RedisTemplate.class);
    @SuppressWarnings("unchecked")
    private final ValueOperations<String, String> valueOps = mock(ValueOperations.class);
    private final PaymentRoutingService routingService = mock(PaymentRoutingService.class);

    private final PaymentConsumer consumer =
            new PaymentConsumer(paymentRepository, redisTemplate, new ObjectMapper(), routingService);

    private final String message =
            "{\"transactionId\":\"txn-1\",\"userEmail\":\"a@b.com\",\"amount\":10.00,\"currency\":\"USD\"}";

    @BeforeEach
    void setUp() {
        when(redisTemplate.opsForValue()).thenReturn(valueOps);
    }

    @Test
    void pendingPayment_isChargedOnce_andApproved() throws Exception {
        Payment payment = paymentWithStatus(PaymentStatus.PENDING);
        when(paymentRepository.findByTransactionId("txn-1")).thenReturn(Optional.of(payment));
        when(routingService.processWithCircuitBreaker(any()))
                .thenReturn(new ProviderResponse(true, "PRIMARY_PROVIDER", "txn-1", "OK"));

        consumer.receivePayment(message);

        verify(routingService, times(1)).processWithCircuitBreaker(any());
        assertThat(payment.getStatus()).isEqualTo(PaymentStatus.APPROVED);
        verify(valueOps).set("txn-1", "APPROVED", Duration.ofHours(24));
    }

    @Test
    void duplicateMessage_forAlreadyApprovedPayment_doesNotChargeAgain() throws Exception {
        Payment payment = paymentWithStatus(PaymentStatus.APPROVED);
        when(paymentRepository.findByTransactionId("txn-1")).thenReturn(Optional.of(payment));

        consumer.receivePayment(message);

        verify(routingService, never()).processWithCircuitBreaker(any());   // no second charge
        verify(paymentRepository, never()).save(any());
    }

    @Test
    void processingFailure_isRethrown_soKafkaCanRetry() {
        Payment payment = paymentWithStatus(PaymentStatus.PENDING);
        when(paymentRepository.findByTransactionId("txn-1")).thenReturn(Optional.of(payment));
        when(routingService.processWithCircuitBreaker(any()))
                .thenThrow(new RuntimeException("Both providers down"));

        assertThatThrownBy(() -> consumer.receivePayment(message))
                .hasMessageContaining("Both providers down");
    }

    private Payment paymentWithStatus(PaymentStatus status) {
        return new Payment("txn-1", "a@b.com", new BigDecimal("10.00"), "USD", status);
    }
}